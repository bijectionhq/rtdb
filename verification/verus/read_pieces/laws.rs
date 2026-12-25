// What a write relies on that is judged on the pieces of `read_pieces`.
use std::collections::BTreeSet;

use crate::{
    erase::binding::{BindingEvidence, BindingRef},
    keyed::{Contained, Grouped, Members, Shown, Tables},
    read_pieces::{all_read, asks_again, binding, closed, holders, names_unread, of_table, scoped, seen},
    submit::{Key, Refusal, ScopedHolderRead, UniqueRead},
};
use vstd::prelude::*;

verus! {

// LAW: a put that finds no row before it stands on a row that was read and has no version. So no row is taken for deleted, or for
// new, because its read is missing.
fn a_row_that_is_not_there_was_read<K, R, M: Tables<K, Vec<R>>>(rows: &M, key: &K) -> (out: bool)
    ensures out ==> (rows.held(*key) matches Some(versions) && versions@.len() == 0),
{
    match of_table(true, rows, key, || {}) {
        Ok(versions) => versions.len() == 0,
        Err(_) => false,
    }
}

// LAW: a guard that says that no row is there has read every key that it pins, and none of them has a version.
fn an_absent_guard_read_every_key<K, P, R, M: Tables<K, Vec<R>>, S: Tables<P, Vec<R>>>(
    rows: &M, sought: &S, predicate: &P, keys: Vec<K>,
) -> (out: bool)
    ensures out ==> forall|i: int| 0 <= i < keys@.len() ==> rows.held(#[trigger] keys@[i]) is Some,
{
    match seen(true, Some(keys), rows, predicate, sought, || {}) {
        Ok(shown) => shown.len() == 0,
        Err(_) => false,
    }
}

// LAW: a row is written under a unit only where a read says that no erase closed it.
fn a_unit_is_open_by_a_read_alone<K, M: Tables<K, bool>, S: Members<K>>(known: &M, awaited: &S, unit: &K) -> (out: bool)
    ensures out ==> known.held(*unit) == Some(false),
{
    match closed(known, awaited, unit, || 0u8, || 1u8) {
        Ok(is_closed) => !is_closed,
        Err(_) => false,
    }
}

// LAW: an erase copies versions into a hold only where every destination was read. Where one was not, the refusal names it, so
// the next round reads it.
fn a_copy_waits_for_each_destination<T, K, V, M: Tables<K, V>, S: Grouped<T>>(asked: Vec<(T, K)>, read: &M) -> (out: Result<(), S>)
    ensures
        out is Ok ==> forall|i: int| 0 <= i < asked@.len() ==> read.held((#[trigger] asked@[i]).1) is Some,
        out matches Err(left) ==> exists|item: T| #[trigger] left.has(item),
{
    let ghost whole = asked@;
    let out: Result<(), S> = all_read(asked, read);
    proof {
        if out is Err {
            let left = out->Err_0;
            let i = choose|i: int| 0 <= i < whole.len() && read.held((#[trigger] whole[i]).1) is None;
            assert(names_unread::<T, K, V, M>(whole, *read, whole.len() as int, whole[i].0));
            assert(left.has(whole[i].0));
        }
    }
    out
}

// LAW: what was not read of the bindings and holders is refused by a refusal that has it read. The caller of the write never hears it.
fn an_unread_holder_is_asked_again<
    B: Tables<BindingRef, BindingEvidence>, U: Tables<UniqueRead, u64>, V, H: Tables<ScopedHolderRead, V>,
    N: FnOnce() -> (BindingRef, Key), C: FnOnce() -> BTreeSet<UniqueRead>, D: FnOnce() -> BTreeSet<ScopedHolderRead>,
>(
    bindings: &B, counts: &U, scopes: &H, point: &BindingRef, unique: &UniqueRead, holder: &ScopedHolderRead, named: N, counted: C, held: D,
) -> (out: Result<(), Refusal>)
    requires call_requires(named, ()), call_requires(counted, ()), call_requires(held, ()),
    ensures
        out matches Err(refusal) ==> asks_again(refusal),
        out is Ok ==> bindings.held(*point) is Some && counts.held(*unique) is Some && scopes.held(*holder) is Some,
{
    if let Err(refusal) = binding(bindings, point, named) { return Err(refusal); }
    if let Err(refusal) = holders(counts, unique, counted) { return Err(refusal); }
    match scoped(scopes, holder, held) {
        Ok(_) => Ok(()),
        Err(refusal) => Err(refusal),
    }
}

}
