//! The first change of a whole table after a basis.
//!
//! A restore in place is a change of every table, so every table is given the same restores. A definition or a drop is a
//! change of its own table alone, so a table is given its own generation and its own definition record. Lean
//! `RTDB.Transaction.WholeChange` proves that a table without such a change keeps its shape. The Verus and the link area are
//! `whole_change`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A change at `at` is one that a guard with the basis `since` has not seen.
// lean-link: whole_change = RTDB.Transaction.WholeChange.counts
pub open spec fn counts(at: u64, since: u64) -> bool { since < at }

pub open spec fn counted(at: Option<u64>, since: u64) -> bool {
    match at { Some(change) => counts(change, since), None => false }
}

/// The change that each restore made.
pub type Marks<R> = spec_fn(R) -> u64;

pub open spec fn one_counts<R>(restores: Seq<R>, marked: Marks<R>, upto: int, since: u64) -> bool {
    exists|i: int| 0 <= i < upto && counts(marked(#[trigger] restores[i]), since)
}

}

/// `first`, or the change at `at` where it counts and is earlier.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires first is Some ==> counted(first, since),
    ensures
        out is Some <==> first is Some || counts(at, since),
        out is Some ==> counted(out, since),
        out is Some && first is Some ==> out->0 <= first->0,
        out is Some && counts(at, since) ==> out->0 <= at,
))]
fn earliest(first: Option<u64>, at: u64, since: u64) -> Option<u64> {
    if at <= since { return first; }
    match first {
        Some(held) => if held <= at { Some(held) } else { Some(at) },
        None => Some(at),
    }
}

/// The first position after `since` that changed the table as a whole. `restores` are all restores of the database, also those
/// that its head keeps as links only, since the first one is the competitor. `generation` is the position that began the
/// table, and `redefined` the first record after the basis that defined or dropped it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|restore: &R| #[trigger] call_requires(marker, (restore,)),
        forall|restore: &R, at: u64| #[trigger] call_ensures(marker, (restore,), at) ==> at == marked@(*restore),
    ensures
        out is Some <==> one_counts(restores@, marked@, restores@.len() as int, since)
            || counted(generation, since) || counted(redefined, since),
        out is Some ==> counted(out, since),
))]
pub fn whole_change<R, M: Fn(&R) -> u64>(
    restores: &[R], marker: M, generation: Option<u64>, redefined: Option<u64>, since: u64,
    #[cfg(verus_keep_ghost)] marked: Ghost<Marks<R>>,
) -> Option<u64> {
    let mut first = None;
    if let Some(at) = generation { first = earliest(first, at, since); }
    if let Some(at) = redefined { first = earliest(first, at, since); }
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= restores@.len(),
            forall|restore: &R| #[trigger] call_requires(marker, (restore,)),
            forall|restore: &R, at: u64| #[trigger] call_ensures(marker, (restore,), at) ==> at == marked@(*restore),
            first is Some <==> one_counts(restores@, marked@, next as int, since)
                || counted(generation, since) || counted(redefined, since),
            first is Some ==> counted(first, since),
        decreases restores@.len() - next,
    ))]
    while next < restores.len() {
        let at = marker(&restores[next]);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(at == marked@(restores@[next as int]));
            if one_counts(restores@, marked@, next as int + 1, since) {
                let i = choose|i: int| 0 <= i < next as int + 1 && counts(marked@(#[trigger] restores@[i]), since);
                assert(i < next || i == next);
            }
        }
        first = earliest(first, at, since);
        next += 1;
    }
    first
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_restore_changes_every_table_and_a_definition_only_the_table_that_it_names() {
        let first = |restores: &[u64], generation, redefined| whole_change(restores, |at| *at, generation, redefined, 5);
        assert_eq!(first(&[], Some(2), None), None, "a table that nothing names stands");
        assert_eq!(first(&[3, 9, 12], Some(2), None), Some(9));
        assert_eq!(first(&[3, 9], Some(7), Some(8)), Some(7));
        assert_eq!(first(&[5], Some(5), Some(5)), None, "the basis has seen its own position");
        assert_eq!(first(&[], None, Some(6)), Some(6));
    }
}
