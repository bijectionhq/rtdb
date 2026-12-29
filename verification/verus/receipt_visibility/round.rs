//! Connect the actual receipt map access and the query's missing
//! dependency set. Ordered collection laws concern the complete key,
//! including every byte in the Vec rather than its allocation identity.

use super::{account::Account, delivery::{Event, Recorded, Scope}, place::Place, query, slot, timestamp::Timestamp};
use std::collections::{BTreeMap, BTreeSet};
use vstd::{laws_cmp::{obeys_cmp, obeys_cmp_deep_eq}, prelude::*, std_specs::btree::*, view::DeepView};

verus! {

pub(super) type Slot = slot::Slot<Place>;

pub(super) struct Fetched<U> {
    pub(super) events: Vec<Event<Recorded, U>>,
}

impl<U> DeepView for Fetched<U> {
    type V = Seq<Event<Recorded, U>>;
    closed spec fn deep_view(&self) -> Self::V { self.events@ }
}

pub(super) type Rows<U> = BTreeMap<Slot, Fetched<U>>;

pub(super) open spec fn index(scope: Scope<'_>, key: Seq<u8>) -> <Slot as DeepView>::V {
    (scope.anchor, scope.namespace.deep_view(), key)
}

pub(super) open spec fn ordered<U>(rows: &Rows<U>) -> bool {
    &&& obeys_cmp::<Slot>()
    &&& obeys_cmp_deep_eq::<Slot>()
    &&& btree_map_inv(rows)
}

/// One BTreeMap lookup obtains exactly the selected history or returns
/// that slot itself. A fetched empty history is a hit.
pub(super) fn fetch<'a, U>(
    rows: &'a Rows<U>, scope: Scope<'_>, key: &[u8], misses: &mut BTreeSet<Slot>,
) -> (out: Option<&'a Fetched<U>>)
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
pub(super) fn install<U>(
    rows: &mut Rows<U>, scope: Scope<'_>, key: &[u8], fetched: Fetched<U>,
)
    requires ordered(old(rows)),
    ensures
        ordered(final(rows)),
        final(rows).deep_view() == old(rows).deep_view().insert(index(scope, key@), fetched.events@),
{
    let ghost before = *rows;
    slot::store(rows, scope.anchor, scope.namespace, key, fetched);
    let ghost (id, prior) = choose|id: Slot, prior: Option<Fetched<U>>|
        id.0 == scope.anchor && id.1 == scope.namespace && id.2@ == key@
        && #[trigger] btree_map_insert_ensures(&before, rows, id, fetched, prior);
    assert(id.deep_view() == index(scope, key@));
    proof {
        lemma_btree_map_insert_ensures_if_obeys_cmp_deep_eq(&before, rows, id, fetched, prior);
    }
}

fn one_round<U>(
    mut rows: Rows<U>, scope: Scope<'_>, key: &[u8], fetched: Fetched<U>,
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


/// A completed prefetch contributes the effective lower bound and
/// every admitted byte to its owner's accounting.
struct Fetch {
    nonempty: bool,
    requested: Timestamp,
    cut: Timestamp,
    charged: usize,
}

spec fn covers(pass: Fetch, q: i64) -> bool {
    !pass.nonempty || pass.requested.0 <= q || pass.cut.0 <= q
}

#[verifier::opaque]
spec fn total(passes: Seq<Fetch>) -> int
    decreases passes.len(),
{
    if passes.len() == 0 { 0 }
    else { total(passes.drop_last()) + passes.last().charged }
}

spec fn permits(account: Account, q: i64) -> bool {
    account.valid_from.0 <= q
}

spec fn measured(account: Account, passes: Seq<Fetch>) -> bool {
    &&& account.bytes == if total(passes) <= usize::MAX { total(passes) } else { usize::MAX as int }
    &&& forall|q: i64| #[trigger] permits(account, q) <==>
        (forall|i: int| 0 <= i < passes.len() ==> #[trigger] covers(passes[i], q))
}

fn accumulated(passes: &[Fetch]) -> (out: Account)
    ensures measured(out, passes@),
{
    let mut account = Account::EMPTY;
    let mut i = 0;
    assert(measured(account, passes@.take(0))) by { reveal(total); }
    while i < passes.len()
        invariant i <= passes@.len(), measured(account, passes@.take(i as int)),
        decreases passes@.len() - i,
    {
        let ghost prior = account;
        let item = &passes[i];
        let paid = Account::fetched(item.nonempty, item.requested, item.cut, item.charged);
        account.absorb(paid);
        proof {
            let old = passes@.take(i as int);
            let next = passes@.take(i + 1);
            assert(next.drop_last() =~= old);
            assert(next.last() == *item);
            assert(total(next) == total(old) + item.charged) by { reveal(total); }
            assert forall|q: i64| #[trigger] permits(account, q) <==>
                (forall|j: int| 0 <= j < next.len() ==> #[trigger] covers(next[j], q)) by {
                assert(permits(prior, q) <==>
                    (forall|j: int| 0 <= j < old.len() ==> #[trigger] covers(old[j], q)));
                assert(paid.valid_from.0 <= q <==> covers(next[i as int], q));
                assert forall|j: int| 0 <= j < i implies old[j] == next[j] by {}
            }
            assert(measured(account, next));
        }
        i += 1;
    }
    assert(passes@.take(i as int) =~= passes@);
    account
}


/// A single reuse request and the transferred charge separate any
/// two unequal accounts. Empty and full-history rounds at equal cost
/// have exactly the same observations.
fn distinguishing_read(left: &[Fetch], right: &[Fetch]) {
    let a = accumulated(left);
    let b = accumulated(right);
    let q = Timestamp(a.valid_from.0.min(b.valid_from.0));
    let usable = a.covers(q);
    let other = b.covers(q);
    assert(usable <==> (forall|i: int| 0 <= i < left@.len() ==> #[trigger] covers(left@[i], q.0))) by {
        assert(permits(a, q.0) == usable);
    }
    assert(other <==> (forall|i: int| 0 <= i < right@.len() ==> #[trigger] covers(right@[i], q.0))) by {
        assert(permits(b, q.0) == other);
    }
    assert(a == b <==> usable == other && a.bytes == b.bytes);
}

fn optional_bound(lower: Option<Timestamp>, bytes: usize, query: Timestamp) {
    let round = match lower {
        Some(start) => Account::fetched(true, start, start, bytes),
        None => Account::fetched(false, query, query, bytes),
    };
    let allowed = round.covers(query);
    assert(allowed <==> !(lower matches Some(bound) && bound.0 > query.0));
    let full = Account::fetched(true, Timestamp(i64::MIN), query, bytes);
    assert(round == full <==> (lower is None || lower == Some(Timestamp(i64::MIN))));
}

/// Every grouping of adjacent rounds carries the same validity
/// threshold and byte charge, even at the address-space limit.
fn regroup(mut a: Account, mut b: Account, c: Account) {
    let mut left = a;
    left.absorb(b);
    left.absorb(c);
    b.absorb(c);
    a.absorb(b);
    assert(left == a);
}

/// The admission charge for an empty slot is its inline entry plus
/// the owned key. Extra event charges accumulate independently.
fn receipt_cost<T>(key: &[u8], events: usize, time: Timestamp) {
    let width = key.len();
    let entry = slot::retained_bytes::<Place, T>(key);
    let mut account = Account::fetched(true, time, time, entry);
    account.charge(events);
    let ghost bytes = vstd::layout::size_of::<(Slot, T)>() + key@.len() + events;
    assert(account.bytes == if bytes <= usize::MAX { bytes } else { usize::MAX as int });
    assert(account.bytes >= width);
    assert(events == 0 && key@.len() > 0 ==> account.bytes > 0);
}

} // verus!
