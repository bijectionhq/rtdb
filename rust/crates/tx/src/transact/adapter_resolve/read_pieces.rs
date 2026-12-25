//! What the predecessor of a submission answers from the pieces that this round read.
//!
//! A piece that was not read is never answered as one that is not there: a write judged on such an answer would revive a row
//! that was deleted, or lose one that stands. Each function here answers what was read, or the refusal that has the piece read.
//! `verification/verus/read_pieces` mounts this file.

#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

use std::collections::BTreeSet;

use rtdb_typed::{erase::binding::{BindingEvidence, BindingRef}, submit::{ChangeError, IndexedGuardError, Key, Refusal, ScopedHolderRead, UniqueRead}};
use rtdb_value::keyed::{Grouped, Members, Tables};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::keyed::{Contained, Shown};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// The refusals that say only that a piece was not read. None of them is an answer to the caller of the write.
pub(super) open spec fn asks_again(refusal: Refusal) -> bool {
    refusal is EvidenceUnavailable || refusal is BindingUnread || refusal is UniqueUnread || refusal is ScopedHoldersUnread
}

/// `shown` has the rows of `rows`, each once and in their order.
pub(super) open spec fn shows<R>(shown: Seq<&R>, rows: Seq<R>) -> bool {
    shown.len() == rows.len() && forall|i: int| 0 <= i < rows.len() ==> *#[trigger] shown[i] == rows[i]
}

/// The rows that `rows` has for `keys`, one key after the other.
pub(super) open spec fn all_rows<K, R, M: Shown<K, Vec<R>>>(rows: M, keys: Seq<K>) -> Seq<R>
    decreases keys.len(),
{
    if keys.len() == 0 { Seq::empty() } else {
        all_rows::<K, R, M>(rows, keys.drop_last()) + match rows.held(keys.last()) { Some(held) => held@, None => Seq::empty() }
    }
}

/// One of the first `upto` that were asked has the name `item`, and its key was not read.
pub(super) open spec fn names_unread<T, K, V, M: Shown<K, V>>(asked: Seq<(T, K)>, read: M, upto: int, item: T) -> bool {
    exists|i: int| 0 <= i < upto && (#[trigger] asked[i]).0 == item && read.held(asked[i].1) is None
}

} // verus!

/// The clock of the log. One without a batch stands before every row's start.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    time matches Some(at) ==> out == at,
    time is None ==> out == i64::MIN,
))]
pub(super) fn clock(time: Option<i64>) -> i64 {
    match time {
        Some(at) => at,
        None => i64::MIN,
    }
}

/// The piece under `key`. `lacks` notes one that was not read.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(lacks, ()),
    ensures match read.held(*key) {
        Some(held) => out matches Ok(said) && *said == held,
        None => out matches Err(refusal) && refusal is EvidenceUnavailable && call_ensures(lacks, (), ()),
    },
))]
pub(super) fn piece<'a, K, V, M: Tables<K, V>, N: FnOnce()>(read: &'a M, key: &K, lacks: N) -> Result<&'a V, Refusal> {
    match read.get(key) {
        Some(held) => Ok(held),
        None => {
            lacks();
            Err(Refusal::EvidenceUnavailable)
        }
    }
}

/// What was read of a table under `key`. Nothing is read of a table that is not `defined`, and it has nothing.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(lacks, ()),
    ensures
        !defined ==> (out matches Ok(said) && said@.len() == 0),
        defined ==> match read.held(*key) {
            Some(held) => out matches Ok(said) && said@ == held@,
            None => out matches Err(refusal) && refusal is EvidenceUnavailable && call_ensures(lacks, (), ()),
        },
))]
pub(super) fn of_table<'a, K, T, M: Tables<K, Vec<T>>, N: FnOnce()>(
    defined: bool, read: &'a M, key: &K, lacks: N,
) -> Result<&'a [T], Refusal> {
    if !defined { return Ok(&[]); }
    match read.get(key) {
        Some(held) => Ok(held.as_slice()),
        None => {
            lacks();
            Err(Refusal::EvidenceUnavailable)
        }
    }
}

/// What a table declares. The declarations are read whole, so a table under which none stands has none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    declared.held(*table) matches Some(held) ==> out@ == held@,
    declared.held(*table) is None ==> out@.len() == 0,
))]
pub(super) fn listed<'a, K, T, M: Tables<K, Vec<T>>>(declared: &'a M, table: &K) -> &'a [T] {
    match declared.get(table) {
        Some(held) => held.as_slice(),
        None => &[],
    }
}

/// How many versions of a row stand beyond those that are listed. The rows are counted with the listing, so one without a count
/// has none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    beyond.held(*row) matches Some(held) ==> out == held,
    beyond.held(*row) is None ==> out == 0,
))]
pub(super) fn counted<K, M: Tables<K, usize>>(beyond: &M, row: &K) -> usize {
    match beyond.get(row) {
        Some(held) => *held,
        None => 0,
    }
}

/// Puts each of `rows` behind those that are `shown`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures
    final(shown)@.len() == old(shown)@.len() + rows@.len(),
    forall|i: int| 0 <= i < old(shown)@.len() ==> #[trigger] final(shown)@[i] == old(shown)@[i],
    forall|i: int| old(shown)@.len() <= i < final(shown)@.len() ==> *#[trigger] final(shown)@[i] == rows@[i - old(shown)@.len()],
))]
fn show<'a, R>(shown: &mut Vec<&'a R>, rows: &'a [R]) {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost before = shown@; }
    let mut at: usize = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            at <= rows@.len(),
            before == old(shown)@,
            shown@.len() == before.len() + at,
            forall|i: int| 0 <= i < before.len() ==> #[trigger] shown@[i] == before[i],
            forall|i: int| before.len() <= i < shown@.len() ==> *#[trigger] shown@[i] == rows@[i - before.len()],
        decreases rows@.len() - at,
    ))]
    while at < rows.len() {
        shown.push(&rows[at]);
        at += 1;
    }
}

/// The rows that a guard sees. One that pins its keys sees the versions of every one of them, and another what its seek found.
/// Each key that it pins was read, or it sees nothing and is refused.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(lacks, ()),
    ensures
        out matches Err(refusal) ==> refusal is EvidenceUnavailable && call_ensures(lacks, (), ()),
        pinned matches Some(keys) ==> {
            &&& !defined ==> (out matches Ok(seen) && seen@.len() == 0)
            &&& defined ==> (out is Ok <==> forall|i: int| 0 <= i < keys@.len() ==> rows.held(#[trigger] keys@[i]) is Some)
            &&& defined ==> (out matches Ok(seen) ==> shows(seen@, all_rows::<K, R, M>(*rows, keys@)))
        },
        pinned is None ==> match sought.held(*predicate) {
            Some(found) => out matches Ok(seen) && shows(seen@, found@),
            None => out is Err,
        },
))]
pub(super) fn seen<'a, K, P, R, M: Tables<K, Vec<R>>, S: Tables<P, Vec<R>>, N: FnOnce()>(
    defined: bool, pinned: Option<Vec<K>>, rows: &'a M, predicate: &P, sought: &'a S, lacks: N,
) -> Result<Vec<&'a R>, Refusal> {
    let mut seen: Vec<&'a R> = Vec::new();
    let keys = match pinned {
        Some(keys) => keys,
        None => return match sought.get(predicate) {
            Some(found) => {
                show(&mut seen, found.as_slice());
                Ok(seen)
            }
            None => {
                lacks();
                Err(Refusal::EvidenceUnavailable)
            }
        },
    };
    if !defined { return Ok(seen); }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost whole = keys@; }
    let items = keys.into_iter();
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            defined,
            pinned matches Some(k) && k@ == whole,
            iter.seq() == whole,
            call_requires(lacks, ()),
            forall|i: int| 0 <= i < iter.index@ ==> rows.held(#[trigger] whole[i]) is Some,
            shows(seen@, all_rows::<K, R, M>(*rows, whole.take(iter.index@ as int))),
    ))]
    for key in items {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost at = iter.index@ as int; let ghost before = seen@; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(key == whole[at]); }
        match rows.get(&key) {
            Some(held) => {
                show(&mut seen, held.as_slice());
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! {
                    assert(whole.take(at + 1).drop_last() =~= whole.take(at));
                    assert(whole.take(at + 1).last() == whole[at]);
                    let earlier = all_rows::<K, R, M>(*rows, whole.take(at));
                    let now = all_rows::<K, R, M>(*rows, whole.take(at + 1));
                    assert(now == earlier + held@);
                    assert forall|i: int| 0 <= i < now.len() implies *#[trigger] seen@[i] == now[i] by {
                        if i < earlier.len() { assert(seen@[i] == before[i]); }
                    }
                }
            }
            None => {
                #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
                proof! { assert(rows.held(whole[at]) is None); }
                lacks();
                return Err(Refusal::EvidenceUnavailable);
            }
        }
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(whole.take(whole.len() as int) =~= whole); }
    Ok(seen)
}

/// What the reads told of the changes that a guard asks for. Changes that were not read are not known. They are not none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(lacks, ()),
    ensures match read.held(*key) {
        Some(Ok(told)) => out matches Ok(said) && *said == told,
        Some(Err(error)) => out matches Err(said) && said == error,
        None => out matches Err(said) && said is Unavailable && call_ensures(lacks, (), ()),
    },
))]
pub(super) fn changes<'a, K, V, M: Tables<K, Result<V, ChangeError>>, N: FnOnce()>(
    read: &'a M, key: &K, lacks: N,
) -> Result<&'a V, ChangeError> {
    match read.get(key) {
        Some(Ok(told)) => Ok(told),
        Some(Err(error)) => Err(*error),
        None => {
            lacks();
            Err(ChangeError::Unavailable)
        }
    }
}

/// The same for a guard whose places an index names.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(lacks, ()),
    ensures match read.held(*key) {
        Some(Ok(told)) => out matches Ok(said) && *said == told,
        Some(Err(error)) => out matches Err(said) && said == error,
        None => out matches Err(said) && said == IndexedGuardError::History(ChangeError::Unavailable) && call_ensures(lacks, (), ()),
    },
))]
pub(super) fn selection<'a, K, V, M: Tables<K, Result<V, IndexedGuardError>>, N: FnOnce()>(
    read: &'a M, key: &K, lacks: N,
) -> Result<&'a V, IndexedGuardError> {
    match read.get(key) {
        Some(Ok(told)) => Ok(told),
        Some(Err(error)) => Err(*error),
        None => {
            lacks();
            Err(IndexedGuardError::History(ChangeError::Unavailable))
        }
    }
}

/// The evidence of a binding, or the refusal that names the binding and its `carrier`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(named, ()),
    ensures match read.held(*target) {
        Some(held) => out matches Ok(said) && said == held,
        None => out matches Err(Refusal::BindingUnread { binding: unread, carrier }) && call_ensures(named, (), (unread, carrier)),
    },
))]
pub(super) fn binding<M: Tables<BindingRef, BindingEvidence>, F: FnOnce() -> (BindingRef, Key)>(
    read: &M, target: &BindingRef, named: F,
) -> Result<BindingEvidence, Refusal> {
    match read.get(target) {
        Some(held) => Ok(*held),
        None => {
            let (binding, carrier) = named();
            Err(Refusal::BindingUnread { binding, carrier })
        }
    }
}

/// How many rows hold a unique value, or the refusal that names the count to read. A count that was not read is not none.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(named, ()),
    ensures match read.held(*asked) {
        Some(held) => out matches Ok(said) && said == held,
        None => out matches Err(Refusal::UniqueUnread(unread)) && call_ensures(named, (), unread),
    },
))]
pub(super) fn holders<M: Tables<UniqueRead, u64>, F: FnOnce() -> BTreeSet<UniqueRead>>(
    read: &M, asked: &UniqueRead, named: F,
) -> Result<u64, Refusal> {
    match read.get(asked) {
        Some(held) => Ok(*held),
        None => Err(Refusal::UniqueUnread(named())),
    }
}

/// The holder of a scoped value, or the refusal that names the holder to read.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(named, ()),
    ensures match read.held(*asked) {
        Some(held) => out matches Ok(said) && *said == held,
        None => out matches Err(Refusal::ScopedHoldersUnread(unread)) && call_ensures(named, (), unread),
    },
))]
pub(super) fn scoped<'a, V, M: Tables<ScopedHolderRead, V>, F: FnOnce() -> BTreeSet<ScopedHolderRead>>(
    read: &'a M, asked: &ScopedHolderRead, named: F,
) -> Result<&'a V, Refusal> {
    match read.get(asked) {
        Some(held) => Ok(held),
        None => Err(Refusal::ScopedHoldersUnread(named())),
    }
}

/// Whether an erase closed `unit`. A unit that only a page of the closed units knows is refused by `later`, and one that no read
/// asked for by `unread`. Neither is answered as open.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires call_requires(later, ()), call_requires(unread, ()),
    ensures match known.held(*unit) {
        Some(closed) => out matches Ok(said) && said == closed,
        None => out matches Err(error)
            && (if awaited.has(*unit) { call_ensures(later, (), error) } else { call_ensures(unread, (), error) }),
    },
))]
pub(super) fn closed<K, E, M: Tables<K, bool>, S: Members<K>, L: FnOnce() -> E, U: FnOnce() -> E>(
    known: &M, awaited: &S, unit: &K, later: L, unread: U,
) -> Result<bool, E> {
    match known.get(unit) {
        Some(closed) => Ok(*closed),
        None => Err(if awaited.holds(unit) { later() } else { unread() }),
    }
}

/// The names of those that were `asked` and whose keys were not read. None is left out, and none is named that was read.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out is Ok <==> forall|i: int| 0 <= i < asked@.len() ==> read.held((#[trigger] asked@[i]).1) is Some,
    out matches Err(left) ==>
        forall|item: T| #[trigger] left.has(item) <==> names_unread::<T, K, V, M>(asked@, *read, asked@.len() as int, item),
))]
pub(super) fn all_read<T, K, V, M: Tables<K, V>, S: Grouped<T>>(asked: Vec<(T, K)>, read: &M) -> Result<(), S> {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof_decl! { let ghost whole = asked@; }
    let mut left = S::none();
    let mut lacking = false;
    let items = asked.into_iter();
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(iter =>
        invariant
            iter.seq() == whole,
            !lacking <==> forall|i: int| 0 <= i < iter.index@ ==> read.held((#[trigger] whole[i]).1) is Some,
            forall|item: T| #[trigger] left.has(item) <==> names_unread::<T, K, V, M>(whole, *read, iter.index@ as int, item),
    ))]
    for one in items {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost at = iter.index@ as int; let ghost before = left; }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! { assert(one == whole[at]); }
        let (name, key) = one;
        if read.get(&key).is_none() {
            left.enter(name);
            lacking = true;
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert forall|item: T| #[trigger] left.has(item) <==> names_unread::<T, K, V, M>(whole, *read, at + 1, item) by {
                assert(before.has(item) <==> names_unread::<T, K, V, M>(whole, *read, at, item));
                if names_unread::<T, K, V, M>(whole, *read, at, item) {
                    let i = choose|i: int| 0 <= i < at && (#[trigger] whole[i]).0 == item && read.held(whole[i].1) is None;
                    assert(whole[i].0 == item);
                }
                if whole[at].0 == item && read.held(whole[at].1) is None { assert(names_unread::<T, K, V, M>(whole, *read, at + 1, item)); }
                if names_unread::<T, K, V, M>(whole, *read, at + 1, item) {
                    let i = choose|i: int| 0 <= i < at + 1 && (#[trigger] whole[i]).0 == item && read.held(whole[i].1) is None;
                    if i < at { assert(names_unread::<T, K, V, M>(whole, *read, at, item)); }
                }
            }
        }
    }
    if lacking { Err(left) } else { Ok(()) }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;

    fn unnoted() { panic!("a piece that was read is noted as lacking"); }

    #[test]
    fn a_row_that_was_not_read_is_not_absent() {
        let read = BTreeMap::from([(1, vec!['a', 'b']), (2, Vec::new())]);
        assert_eq!(of_table(true, &read, &1, unnoted), Ok(&['a', 'b'][..]));
        assert_eq!(of_table(true, &read, &2, unnoted), Ok(&[][..]));
        assert_eq!(of_table(false, &read, &3, unnoted), Ok(&[][..]));
        let mut noted = false;
        assert_eq!(of_table(true, &read, &3, || noted = true), Err(Refusal::EvidenceUnavailable));
        assert!(noted);
        assert_eq!(piece(&read, &3, || {}), Err(Refusal::EvidenceUnavailable));
    }

    #[test]
    fn a_guard_sees_every_key_that_it_pins_or_none() {
        let rows = BTreeMap::from([(1, vec!['a', 'b']), (2, Vec::new()), (3, vec!['c'])]);
        let sought = BTreeMap::from([("all", vec!['d'])]);
        assert_eq!(seen(true, Some(vec![1, 2, 3]), &rows, &"all", &sought, unnoted), Ok(vec![&'a', &'b', &'c']));
        assert_eq!(seen(true, Some(vec![1, 4]), &rows, &"all", &sought, || {}), Err(Refusal::EvidenceUnavailable));
        assert_eq!(seen(false, Some(vec![4]), &rows, &"all", &sought, unnoted), Ok(Vec::new()));
        assert_eq!(seen(false, None, &rows, &"all", &sought, unnoted), Ok(vec![&'d']));
        assert_eq!(seen(true, None, &rows, &"some", &sought, || {}), Err(Refusal::EvidenceUnavailable));
    }

    #[test]
    fn a_unit_that_no_read_knows_is_not_open() {
        let (known, awaited) = (BTreeMap::from([(1, true), (2, false)]), BTreeSet::from([3]));
        let asked = |unit| closed(&known, &awaited, &unit, || "later", || "unread");
        assert_eq!([asked(1), asked(2), asked(3), asked(4)], [Ok(true), Ok(false), Err("later"), Err("unread")]);
    }

    #[test]
    fn every_key_that_was_not_read_is_named() {
        let read = BTreeMap::from([(1, ()), (3, ())]);
        assert_eq!(all_read::<_, _, _, _, BTreeSet<_>>(vec![('a', 1), ('c', 3)], &read), Ok(()));
        assert_eq!(all_read(vec![('b', 2), ('a', 1), ('d', 4)], &read), Err(BTreeSet::from(['b', 'd'])));
    }
}
