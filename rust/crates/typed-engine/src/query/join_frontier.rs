//! Which keys of a join are settled, which are still to read, and where a run goes on.
//!
//! A join asks for the partners of many keys at once. The reply holds the partners of the keys below its bound, and of no key
//! behind it. So each key asked for is settled, or still open, or the one key whose partners alone filled the reply. A key
//! that were none of these would lose its rows, and one that were two of them would give its rows twice.
//!
//! `verification/verus/join_frontier` mounts this file.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::{planning::join_runs::compare, query::equijoin::{left_alone, Mode}};
use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::{laws_cmp::obeys_cmp, prelude::*};

#[cfg(verus_keep_ghost)]
use rtdb_typed_model::query::join_mode::stands_alone;
#[cfg(verus_keep_ghost)]
use rtdb_typed_model::planning::join_runs::{compared, rising, slot_of, slots_chain, slots_mirror};

/// The keys that are still to read. Those before it are settled.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Frontier<K> {
    /// Nothing is read yet. A row without a key is open only here: the first reply settles it.
    All,
    From(K),
    After(K),
    Done,
}

/// How a run of partners goes on after a page of it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum After {
    /// The left row is settled, and it is given `alone` where no partner matched it.
    Settled { alone: bool },
    /// The page is used up, and the run has another.
    Next,
    /// The rows of the page behind the first `skip` are not used. The same page is read again.
    Again { skip: usize },
}

#[cfg(verus_keep_ghost)]
verus! {
/// The key of a row is still to read.
pub(super) open spec fn open_to<K: Ord>(frontier: Frontier<K>, slot: Option<K>) -> bool {
    match frontier {
        Frontier::All => true,
        Frontier::From(bound) => slot is Some && compared(slot, Some(bound)) != Ordering::Less,
        Frontier::After(hot) => compared(slot, Some(hot)) == Ordering::Greater,
        Frontier::Done => false,
    }
}

/// The key stands before the bound of a reply. A reply without a bound holds the partners of every key.
pub open spec fn before<K: Ord>(slot: Option<K>, below: Option<K>) -> bool {
    below is None || compared(slot, below) == Ordering::Less
}

/// A reply whose first key is `from` holds every partner of `key`.
pub open spec fn settled<K: Ord>(from: Option<K>, below: Option<K>, key: K) -> bool {
    compared(from, Some(key)) != Ordering::Greater && before(Some(key), below)
}

pub open spec fn same<K: Ord>(a: K, b: K) -> bool { compared(Some(a), Some(b)) == Ordering::Equal }

/// What a reply to the keys from `least` on leaves open.
pub(super) open spec fn accounts<K: Ord>(least: K, below: Option<K>, any: bool, rest: Frontier<K>) -> bool {
    &&& any == before(Some(least), below)
    // No key is lost. Only a reply that settles nothing leaves out a key, its first one.
    &&& forall|key: K| compared(Some(least), Some(key)) != Ordering::Greater
        ==> #[trigger] settled(Some(least), below, key) || open_to(rest, Some(key)) || (!any && same(least, key))
    // None is read twice.
    &&& forall|key: K| #[trigger] settled(Some(least), below, key) ==> !open_to(rest, Some(key))
    &&& forall|key: K| #[trigger] open_to(rest, Some(key)) ==> compared(Some(least), Some(key)) != Ordering::Greater
}

proof fn a_reply_accounts<K: Ord>(least: K, below: Option<K>, key: K)
    requires obeys_cmp::<K>(),
    ensures
        below matches Some(bound) && before(Some(least), below) && open_to(Frontier::From(bound), Some(key))
            ==> compared(Some(least), Some(key)) != Ordering::Greater,
        !before(Some(least), below) ==> !settled(Some(least), below, key),
        compared(Some(least), Some(key)) == Ordering::Less <==> open_to(Frontier::After(least), Some(key)),
{
    slots_mirror(Some(least), Some(key));
    if let Some(bound) = below {
        slots_mirror(Some(key), Some(bound));
        slots_mirror(Some(least), Some(bound));
        if compared(Some(least), Some(bound)) != Ordering::Greater && compared(Some(bound), Some(key)) != Ordering::Greater {
            slots_chain(Some(least), Some(bound), Some(key));
        }
        if compared(Some(bound), Some(least)) != Ordering::Greater && compared(Some(least), Some(key)) != Ordering::Greater {
            slots_chain(Some(bound), Some(least), Some(key));
        }
    }
}

/// A bound that is open itself opens nothing that was settled.
proof fn a_bound_opens_nothing<K: Ord>(frontier: Frontier<K>, bound: K, slot: Option<K>)
    requires obeys_cmp::<K>(), open_to(frontier, Some(bound)), open_to(Frontier::From(bound), slot),
    ensures open_to(frontier, slot),
{
    slots_mirror(slot, Some(bound));
    match frontier {
        Frontier::From(least) => {
            slots_mirror(Some(bound), Some(least));
            slots_mirror(slot, Some(least));
            slots_chain(Some(least), Some(bound), slot);
        }
        Frontier::After(hot) => {
            slots_mirror(Some(bound), Some(hot));
            slots_mirror(slot, Some(hot));
            slots_chain(Some(hot), Some(bound), slot);
        }
        _ => {}
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<K: Ord> Frontier<K> {
    /// What a reply to the keys from `least` on leaves to read, and whether it settles a key. A reply that settles none has
    /// the partners of `least` alone, which are then read as a run.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures obeys_cmp::<K>() ==> accounts(least, below, out.0, out.1),
    ))]
    pub(super) fn opened(least: K, below: Option<K>) -> (bool, Self) {
        #[cfg(verus_keep_ghost)]
        proof! {
            if obeys_cmp::<K>() {
                assert forall|key: K| true implies
                    (compared(Some(least), Some(key)) == Ordering::Less <==> #[trigger] open_to(Frontier::After(least), Some(key))) by {
                    a_reply_accounts(least, below, key);
                }
                assert forall|key: K| !before(Some(least), below) implies !#[trigger] settled(Some(least), below, key) by {
                    a_reply_accounts(least, below, key);
                }
                if below is Some {
                    let bound = below->Some_0;
                    assert forall|key: K| before(Some(least), below) && #[trigger] open_to(Frontier::From(bound), Some(key))
                        implies compared(Some(least), Some(key)) != Ordering::Greater by {
                        a_reply_accounts(least, below, key);
                    }
                }
            }
        }
        match below {
            None => (true, Self::Done),
            Some(bound) => match compare(Some(&least), Some(&bound)) {
                Ordering::Less => (true, Self::From(bound)),
                Ordering::Equal | Ordering::Greater => (false, Self::After(least)),
            },
        }
    }

    /// Whether the key of a row is still to read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures obeys_cmp::<K>() ==> out == open_to(*self, slot_of(slot))))]
    pub(super) fn admits(&self, slot: Option<&K>) -> bool {
        match self {
            Self::All => true,
            Self::From(bound) => slot.is_some() && !matches!(compare(slot, Some(bound)), Ordering::Less),
            Self::After(hot) => matches!(compare(slot, Some(hot)), Ordering::Greater),
            Self::Done => false,
        }
    }

    /// Whether a reply with this bound settles a row that was open. It settles every row without a key.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures obeys_cmp::<K>() ==> out == (open_to(*self, slot_of(slot)) && before(slot_of(slot), slot_of(below))),
    ))]
    pub(super) fn settles(&self, below: Option<&K>, slot: Option<&K>) -> bool {
        self.admits(slot) && (below.is_none() || matches!(compare(slot, below), Ordering::Less))
    }

    /// What is open after a reply with this bound. Each row that was open is settled by it ([`Self::settles`]) or open still.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures obeys_cmp::<K>() && (below matches Some(bound) ==> open_to(*self, Some(bound))) ==> {
            &&& forall|slot: Option<K>| #[trigger] open_to(out, slot) ==> open_to(*self, slot) && !before(slot, below)
            &&& forall|slot: Option<K>| #[trigger] open_to(*self, slot) && !before(slot, below) ==> open_to(out, slot)
        },
    ))]
    pub(super) fn behind(&self, below: Option<K>) -> Self {
        #[cfg(verus_keep_ghost)]
        proof! {
            if below is Some {
                let bound = below->Some_0;
                if obeys_cmp::<K>() && open_to(*self, Some(bound)) {
                    assert forall|slot: Option<K>| #[trigger] open_to(Frontier::From(bound), slot) implies open_to(*self, slot) by {
                        a_bound_opens_nothing(*self, bound, slot);
                    }
                }
            }
        }
        match below {
            None => Self::Done,
            Some(bound) => Self::From(bound),
        }
    }
}

/// Whether a reply to the keys from `from` on, with this bound, holds every partner of `key`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures obeys_cmp::<K>() ==> out == settled(slot_of(from), slot_of(below), *key),
))]
pub(super) fn holds_partners<K: Ord>(from: Option<&K>, below: Option<&K>, key: &K) -> bool {
    !matches!(compare(from, Some(key)), Ordering::Greater)
        && (below.is_none() || matches!(compare(Some(key), below), Ordering::Less))
}

/// How many of these ascending keys stand before the last one. More rows with the last key can follow behind them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= keys@.len(), keys@.len() > 0 ==> out < keys@.len(),
        obeys_cmp::<K>() && rising(keys@) ==> forall|i: int| 0 <= i < keys@.len()
            ==> (i < out) == (compared(#[trigger] keys@[i], keys@[keys@.len() - 1]) == Ordering::Less),
))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(super) fn before_last_key<K: Ord>(keys: &[Option<K>]) -> usize {
    if keys.is_empty() { return 0; }
    let end = keys.len() - 1;
    let mut at = end;
    #[cfg(verus_keep_ghost)]
    proof! { if obeys_cmp::<K>() { slots_mirror(keys@[end as int], keys@[end as int]); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= end, end == keys@.len() - 1,
            obeys_cmp::<K>() ==> forall|i: int| at <= i <= end
                ==> compared(#[trigger] keys@[i], keys@[end as int]) == Ordering::Equal,
        decreases at,
    ))]
    while at > 0 && matches!(compare(keys[at - 1].as_ref(), keys[end].as_ref()), Ordering::Equal) { at -= 1; }
    #[cfg(verus_keep_ghost)]
    proof! {
        if obeys_cmp::<K>() && rising(keys@) {
            assert forall|i: int| 0 <= i < at implies compared(#[trigger] keys@[i], keys@[end as int]) == Ordering::Less by {
                let (near, last) = (keys@[at - 1], keys@[end as int]);
                assert(compared(near, last) != Ordering::Greater);
                if i < at - 1 {
                    assert(compared(keys@[i], near) != Ordering::Greater);
                    slots_chain(keys@[i], near, last);
                }
            }
        }
    }
    at
}

/// Where the run of a left row stands once the first `looked` rows of a page were asked. `decided` says that no further
/// partner can change what the left row gives, `more` that the run has another page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires looked <= page, decided ==> matched,
    ensures
        // A left row is settled only where every partner was asked, or where none can change it.
        out matches After::Settled { alone } ==> (decided || (looked == page && !more)) && alone == (!matched && stands_alone(mode, false)),
        out matches After::Next ==> !decided && looked == page && more,
        // No row that was asked is asked again, and none is passed over.
        out matches After::Again { skip } ==> !decided && skip == looked && looked < page,
))]
pub(super) fn after_page(mode: Mode, matched: bool, decided: bool, looked: usize, page: usize, more: bool) -> After {
    if !decided && looked < page { return After::Again { skip: looked }; }
    if !decided && more { return After::Next; }
    After::Settled { alone: !matched && left_alone(mode, false) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn each_key_is_settled_or_open_or_the_one_that_filled_the_reply() {
        for below in [None, Some(3), Some(4), Some(5), Some(9)] {
            let (any, rest) = Frontier::opened(4, below);
            assert_eq!(any, below.is_none_or(|bound| bound > 4));
            for key in 4..12 {
                let told = [holds_partners(Some(&4), below.as_ref(), &key), rest.admits(Some(&key)), !any && key == 4];
                assert_eq!(told.iter().filter(|said| **said).count(), 1, "{below:?} {key}");
            }
        }
    }

    #[test]
    fn a_row_without_a_key_is_settled_by_the_first_reply() {
        let first = Frontier::All;
        assert!(first.settles(Some(&5), None) && first.settles(Some(&5), Some(&4)) && !first.settles(Some(&5), Some(&5)));
        let rest = first.behind(Some(5));
        assert!(!rest.admits(None) && !rest.admits(Some(&4)) && rest.admits(Some(&5)));
        assert!(!rest.behind(None).admits(Some(&9)));
    }

    #[test]
    fn the_rows_of_the_last_key_are_left_out() {
        assert_eq!(before_last_key(&[Some(1), Some(2), Some(2)]), 1);
        assert_eq!(before_last_key(&[Some(2), Some(2)]), 0);
        assert_eq!(before_last_key::<i64>(&[]), 0);
    }
}
