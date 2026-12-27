//! The page of a maintained ranked join, from the buckets in which the join keeps the partners of its left rows.
//!
//! [`page`] asks for the partners of a left row and for whether it has one. Both questions are answered here from one bucket, and
//! it is proved that both speak of the same partners: those of the bucket, in the order of their keys.

#![allow(unexpected_cfgs)]

#[path = "joined_buckets_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod joined_buckets_step;

use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_ord, obeys_partial_cmp_spec_properties}, prelude::*,
    std_specs::{btree::*, cmp::{OrdSpec, PartialOrdSpec}, iter::IteratorSpec},
};

use super::joined_page::{self, JoinedPage, PartnerStored};
#[cfg(verus_keep_ghost)]
use super::joined_page::{ends, joined, missing_payload, shown, starts, unpaired};
use crate::query::join_mode::Mode;

#[cfg(verus_keep_ghost)]
verus! {

/// The keys have a lawful order, and the map was built by its own functions.
pub open spec fn kept<K, V>(bucket: Option<&BTreeMap<K, V>>) -> bool {
    bucket is Some ==> key_obeys_cmp_spec::<K>() && btree_map_wf(bucket->0)
}

pub open spec fn sorted<K, V>(bucket: BTreeMap<K, V>, keys: Seq<K>) -> bool {
    increasing_seq(keys) && keys.to_set() == bucket@.dom()
}

/// The partners in a bucket, in the order of their keys. A left row without a bucket has none.
pub open spec fn partners_of<K, V>(bucket: Option<&BTreeMap<K, V>>) -> Seq<V> {
    match bucket {
        None => Seq::empty(),
        Some(bucket) => {
            let keys = choose|keys: Seq<K>| #[trigger] sorted(*bucket, keys);
            Seq::new(keys.len(), |i: int| bucket@[keys[i]])
        },
    }
}

pub open spec fn all_partners<K, V>(lefts: Seq<Option<&BTreeMap<K, V>>>) -> Seq<Seq<V>> {
    Seq::new(lefts.len(), |left: int| partners_of(lefts[left]))
}

/// `seen` is what a walk over the bucket gives.
spec fn walked<K, V>(bucket: BTreeMap<K, V>, seen: Seq<&V>) -> bool {
    exists|keys: Seq<K>| #![trigger increasing_seq(keys)] {
        &&& increasing_seq(keys)
        &&& keys.to_set() == bucket@.dom()
        &&& keys.len() == seen.len()
        &&& forall|i: int| 0 <= i < seen.len() ==> *#[trigger] seen[i] == bucket@[keys[i]]
    }
}

proof fn never_both_less<K: Ord>(x: K, y: K)
    requires obeys_cmp::<K>(),
    ensures !(x.cmp_spec(&y) is Less && y.cmp_spec(&x) is Less),
{
    reveal(obeys_partial_cmp_spec_properties);
    reveal(obeys_cmp_ord);
    assert(x.partial_cmp_spec(&y) == Some(x.cmp_spec(&y)));
    assert(y.partial_cmp_spec(&x) == Some(y.cmp_spec(&x)));
}

/// What stands before the last key of one list stands before it in the other.
proof fn before_the_last<K: Ord>(a: Seq<K>, b: Seq<K>)
    requires
        obeys_cmp::<K>(), increasing_seq(a), a.to_set() == b.to_set(), a.len() > 0, b.len() > 0, a.last() == b.last(),
    ensures forall|key: K| a.drop_last().to_set().contains(key) ==> b.drop_last().to_set().contains(key),
{
    axiom_increasing_seq_meaning(a);
    assert forall|key: K| a.drop_last().to_set().contains(key) implies b.drop_last().to_set().contains(key) by {
        let p = choose|p: int| 0 <= p < a.drop_last().len() && a.drop_last()[p] == key;
        assert(a[p] == key);
        assert(a.to_set().contains(key));
        assert(b.to_set().contains(key));
        let q = choose|q: int| 0 <= q < b.len() && b[q] == key;
        if q == b.len() - 1 {
            assert(a[p].cmp_spec(&a[a.len() - 1]) is Less);
            never_both_less(key, key);
        }
        assert(b.drop_last()[q] == key);
    }
}

/// The keys of a set have one increasing order.
proof fn one_order<K: Ord>(a: Seq<K>, b: Seq<K>)
    requires obeys_cmp::<K>(), increasing_seq(a), increasing_seq(b), a.to_set() == b.to_set(),
    ensures a == b,
    decreases a.len(),
{
    axiom_increasing_seq_meaning(a);
    axiom_increasing_seq_meaning(b);
    if a.len() == 0 || b.len() == 0 {
        if a.len() > 0 { assert(a.to_set().contains(a[0])); assert(b.to_set().contains(a[0])); }
        if b.len() > 0 { assert(b.to_set().contains(b[0])); assert(a.to_set().contains(b[0])); }
        assert(a =~= b);
        return;
    }
    let (x, y) = (a[a.len() - 1], b[b.len() - 1]);
    assert(a.to_set().contains(x));
    assert(b.to_set().contains(y));
    assert(b.to_set().contains(x));
    assert(a.to_set().contains(y));
    let i = choose|i: int| 0 <= i < a.len() && a[i] == y;
    let j = choose|j: int| 0 <= j < b.len() && b[j] == x;
    if i < a.len() - 1 {
        assert(a[i].cmp_spec(&a[a.len() - 1]) is Less);
        if j < b.len() - 1 { assert(b[j].cmp_spec(&b[b.len() - 1]) is Less); }
        never_both_less(x, y);
    }
    assert(x == y);
    let (c, d) = (a.drop_last(), b.drop_last());
    axiom_increasing_seq_meaning(c);
    axiom_increasing_seq_meaning(d);
    before_the_last(a, b);
    before_the_last(b, a);
    assert(c.to_set() =~= d.to_set());
    one_order(c, d);
    assert(a =~= c.push(x));
    assert(b =~= d.push(y));
}

/// A walk gives the partners of the bucket, whoever walks and how often.
proof fn a_walk_gives_the_partners<K: Ord, V>(bucket: &BTreeMap<K, V>, seen: Seq<&V>)
    requires kept(Some(bucket)), walked(*bucket, seen),
    ensures
        seen.len() == partners_of(Some(bucket)).len(),
        forall|i: int| 0 <= i < seen.len() ==> *#[trigger] seen[i] == partners_of(Some(bucket))[i],
{
    broadcast use axiom_key_obeys_cmp_spec_meaning;
    let keys = choose|keys: Seq<K>| #![trigger increasing_seq(keys)] {
        &&& increasing_seq(keys)
        &&& keys.to_set() == bucket@.dom()
        &&& keys.len() == seen.len()
        &&& forall|i: int| 0 <= i < seen.len() ==> *#[trigger] seen[i] == bucket@[keys[i]]
    };
    assert(sorted(*bucket, keys));
    let told = choose|keys: Seq<K>| #[trigger] sorted(*bucket, keys);
    one_order(keys, told);
}

}

/// Whether the bucket holds a partner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires kept(bucket),
    ensures out == (partners_of(bucket).len() > 0),
))]
fn has_partner<K: Ord, V>(bucket: Option<&BTreeMap<K, V>>) -> bool {
    match bucket {
        None => false,
        Some(bucket) => {
            let _values = bucket.values();
            #[cfg(verus_keep_ghost)]
            proof! { a_walk_gives_the_partners(bucket, IteratorSpec::remaining(&_values)); }
            joined_buckets_step::has_partner_count(bucket.len())
        }
    }
}

/// The first `most` partners of the bucket, and whether it has others.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires kept(bucket),
    ensures starts(partners_of(bucket), most as nat, out),
))]
fn first_partners<'a, K: Ord, R>(
    bucket: Option<&'a BTreeMap<K, PartnerStored<R>>>, most: usize,
) -> (Vec<&'a PartnerStored<R>>, bool) {
    let mut found: Vec<&'a PartnerStored<R>> = Vec::new();
    let Some(bucket) = bucket else { return joined_buckets_step::exhausted(found) };
    let limit = joined_buckets_step::prefix_length(bucket.len(), most);
    let mut values = bucket.values();
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost all = IteratorSpec::remaining(&values); }
    #[cfg(verus_keep_ghost)]
    proof! {
        a_walk_gives_the_partners(bucket, all);
        assert(all.skip(0) =~= all);
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            found@.len() <= limit, limit == joined_buckets_step::take_count(bucket.len(), most),
            forall|i: int| 0 <= i < found@.len() ==> #[trigger] found@[i] == all[i],
            IteratorSpec::remaining(&values) == all.skip(found@.len() as int),
            all.len() == bucket.len(), all.len() == partners_of(Some(bucket)).len(),
            forall|i: int| 0 <= i < all.len() ==> *#[trigger] all[i] == partners_of(Some(bucket))[i],
        decreases limit - found@.len(),
    ))]
    while joined_buckets_step::needs_partner(found.len(), limit) {
        let Some(partner) = values.next() else { return joined_buckets_step::exhausted(found) };
        #[cfg(verus_keep_ghost)]
        proof! { assert(all.skip(found@.len() as int).drop_first() =~= all.skip((found@.len() + 1) as int)); }
        found = joined_buckets_step::append(found, partner);
    }
    (found, bucket.len() > most)
}

/// The first `limit` pairs of the join, whose left rows have their partners in these buckets. There is no page where [`page`]
/// gives none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|left: int| 0 <= left < lefts@.len() ==> kept(#[trigger] lefts@[left]),
    ensures
        limit == 0 ==> out is None,
        out is None ==> limit == 0 || missing_payload(mode, limit as int, all_partners(lefts@)),
        out matches Some(page) ==> {
            let all = all_partners(lefts@);
            let whole = joined(mode, all);
            &&& page.has_more == (whole.len() > limit)
            &&& shown(page.pairs@) == if page.has_more { whole.take(limit as int) } else { whole }
            &&& exists|end: int| #[trigger] ends(mode, limit as int, all, end) && (page.has_more == (end < all.len()))
                && page.omitted == unpaired(mode, all.take(end))
        },
))]
pub(super) fn bucket_page<'a, K: Ord, R>(
    mode: Mode, limit: usize, lefts: &[Option<&'a BTreeMap<K, PartnerStored<R>>>],
) -> Option<JoinedPage<'a, R>> {
    if !joined_buckets_step::can_page(limit) { return None; }
    let any = {
        #[cfg_attr(verus_keep_ghost, verus_spec(matched =>
            requires left < lefts@.len(), kept(lefts@[left as int]),
            ensures matched == (partners_of(lefts@[left as int]).len() > 0),
        ))]
        |left: usize| -> bool { has_partner(joined_buckets_step::bucket_at(lefts, left)) }
    };
    let first = {
        #[cfg_attr(verus_keep_ghost, verus_spec(found =>
            requires left < lefts@.len(), kept(lefts@[left as int]),
            ensures starts(partners_of(lefts@[left as int]), most as nat, found),
        ))]
        |left: usize, most: usize| -> (Vec<&'a PartnerStored<R>>, bool) {
            first_partners(joined_buckets_step::bucket_at(lefts, left), most)
        }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(all_partners(lefts@)) }
    let out = joined_page::page(mode, limit, lefts.len(), any, first);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markers_refuse_only_a_page_that_needs_the_payload() {
        let bucket = BTreeMap::from([(1, PartnerStored::Row('a')), (2, PartnerStored::Marker)]);
        let lefts = [Some(&bucket), None];
        for mode in [Mode::Inner, Mode::Left] {
            assert!(bucket_page(mode, 0, &lefts).is_none());
            let first = bucket_page(mode, 1, &lefts).unwrap();
            assert_eq!(first.pairs, vec![(0, Some(&'a'))]);
            assert!(first.has_more);
            assert!(bucket_page(mode, 2, &lefts).is_none());
        }
        assert_eq!(bucket_page(Mode::Semi, 2, &lefts).unwrap().pairs, vec![(0, None)]);
        assert_eq!(bucket_page(Mode::Anti, 2, &lefts).unwrap().pairs, vec![(1, None)]);
    }

    #[test]
    fn a_bucket_tells_its_first_partners_and_whether_it_has_others() {
        let bucket = BTreeMap::from([(2, PartnerStored::Row('b')), (1, PartnerStored::Row('a')), (3, PartnerStored::Marker)]);
        let (a, b, marker) = (PartnerStored::Row('a'), PartnerStored::Row('b'), PartnerStored::Marker);
        assert_eq!(first_partners(Some(&bucket), 0), (vec![], true));
        assert_eq!(first_partners(Some(&bucket), 2), (vec![&a, &b], true));
        assert_eq!(first_partners(Some(&bucket), 3), (vec![&a, &b, &marker], false));
        assert_eq!(first_partners(Some(&bucket), 9), (vec![&a, &b, &marker], false));
        assert_eq!(first_partners(None::<&BTreeMap<i32, PartnerStored<char>>>, 1), (vec![], false));
        assert!(has_partner(Some(&bucket)) && !has_partner(Some(&BTreeMap::<i32, char>::new())) && !has_partner::<i32, char>(None));
        let pairs = bucket_page(Mode::Inner, 2, &[None, Some(&bucket)]).unwrap();
        assert_eq!((pairs.pairs, pairs.omitted, pairs.has_more), (vec![(1, Some(&'a')), (1, Some(&'b'))], 1, true));
    }
}
