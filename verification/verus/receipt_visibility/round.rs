//! Connect the actual receipt map access and the query's missing
//! dependency set. Ordered collection laws concern the complete key,
//! including every byte in the Vec rather than its allocation identity.

use super::{delivery::{Event, Recorded, Scope}, place::Place, query, slot};
use std::collections::{BTreeMap, BTreeSet};
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_deep_eq}, prelude::*, std_specs::btree::*, view::DeepView};

verus! {

pub(super) type Slot = slot::Slot<Place>;

pub(super) struct Fetched<R, U> {
    pub(super) events: Vec<Event<Recorded<R>, U>>,
}

impl<R, U> DeepView for Fetched<R, U> {
    type V = Seq<Event<Recorded<R>, U>>;
    closed spec fn deep_view(&self) -> Self::V { self.events@ }
}

pub(super) type Rows<R, U> = BTreeMap<Slot, Fetched<R, U>>;

pub(super) open spec fn index(scope: Scope<'_>, key: Seq<u8>) -> <Slot as DeepView>::V {
    (scope.anchor, scope.namespace.deep_view(), key)
}

pub(super) open spec fn ordered<R, U>(rows: &Rows<R, U>) -> bool {
    &&& obeys_cmp::<Slot>()
    &&& obeys_cmp_deep_eq::<Slot>()
    &&& btree_map_inv(rows)
}

/// One BTreeMap lookup obtains exactly the selected history or returns
/// that slot itself. A fetched empty history is a hit.
pub(super) fn fetch<'a, R, U>(
    rows: &'a Rows<R, U>, scope: Scope<'_>, key: &[u8], misses: &mut BTreeSet<Slot>,
) -> (out: Option<&'a Fetched<R, U>>)
    requires ordered(rows), btree_set_inv(old(misses)),
    ensures
        btree_set_inv(final(misses)),
        out is Some <==> rows.deep_view().contains_key(index(scope, key@)),
        out matches Some(row) ==> row.events@ == rows.deep_view()[index(scope, key@)]
            && *final(misses) == *old(misses),
        out is None ==> final(misses)@.len() > 0
            && final(misses).deep_view() == old(misses).deep_view().insert(index(scope, key@)),
{
    let fetched = slot::probe(rows, scope.anchor, scope.namespace, key);
    let ghost chosen = choose|id: Slot| slot::read_as(rows, scope.anchor, scope.namespace, key@, id, fetched);
    assert(chosen.deep_view() == index(scope, key@));
    proof {
        lemma_btree_map_get_ensures_if_obeys_cmp_deep_eq(rows, &chosen, slot::retrieved(fetched));
    }
    assert(fetched is Ok <==> rows.deep_view().contains_key(index(scope, key@)));
    query::require(fetched, misses)
}

/// The caller can catch a missing-read error and return an arbitrary
/// provisional value. Neither it nor a provisional error can escape.
fn suppress<T, E, K: Ord + DeepView>(
    key: K, result: Result<T, E>, mut misses: BTreeSet<K>,
)
    requires btree_set_inv(&misses), obeys_cmp::<K>(), obeys_cmp_deep_eq::<K>(),
{
    let ghost prior = misses;
    let accessed = query::require(Err::<(), K>(key), &mut misses);
    assert(accessed is None);
    assert(misses.deep_view() == prior.deep_view().insert(key.deep_view()));
    assert(misses@.len() > 0);
    let reply = query::answer(result, misses);
    assert(reply == Ok(query::Lookup::NeedReads(misses)));
}


/// A prefetch at one slot installs that history and leaves every other
/// slot unchanged, including another namespace or place of this key.
pub(super) fn install<R, U>(
    rows: &mut Rows<R, U>, scope: Scope<'_>, key: &[u8], fetched: Fetched<R, U>,
)
    requires ordered(old(rows)),
    ensures
        ordered(final(rows)),
        final(rows).deep_view() == old(rows).deep_view().insert(index(scope, key@), fetched.events@),
{
    let ghost before = *rows;
    slot::store(rows, scope.anchor, scope.namespace, key, fetched);
    let ghost (id, prior) = choose|id: Slot, prior: Option<Fetched<R, U>>|
        id.0 == scope.anchor && id.1 == scope.namespace && id.2@ == key@
        && #[trigger] btree_map_insert_ensures(&before, rows, id, fetched, prior);
    assert(id.deep_view() == index(scope, key@));
    proof {
        lemma_btree_map_insert_ensures_if_obeys_cmp_deep_eq(&before, rows, id, fetched, prior);
    }
}

fn one_round<R, U>(
    mut rows: Rows<R, U>, scope: Scope<'_>, key: &[u8], fetched: Fetched<R, U>,
)
    requires ordered(&rows),
{
    let mut misses = BTreeSet::new();
    let first = fetch(&rows, scope, key, &mut misses);
    let response = query::answer(Ok::<_, ()>(first), misses);
    if first.is_none() {
        assert(response == Ok(query::Lookup::NeedReads(misses)));
        assert(misses.deep_view() =~= set![index(scope, key@)]);
    } else {
        assert(response == Ok(query::Lookup::Found(first)));
    }
    install(&mut rows, scope, key, fetched);
    let mut again = BTreeSet::new();
    let read = fetch(&rows, scope, key, &mut again);
    assert(read matches Some(row) && row.events@ == fetched.events@);
    let complete = query::answer(Ok::<_, ()>(read), again);
    assert(complete == Ok(query::Lookup::Found(read)));
}

} // verus!
