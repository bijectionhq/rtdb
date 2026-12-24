//! The specification that stands for `maintained/window_maps.rs`. Scores, keys and their order have no definition here:
//! the proof holds for every strict total order.

use vstd::prelude::*;
use crate::window_step::strict;

verus! {

#[derive(Clone, Copy)]
pub enum TopKOrder { Ascending, Descending }

/// Why a window ended. The proof looks at no reason.
#[derive(Clone, Copy)]
pub struct RefillReason;

#[verifier::reject_recursive_types(S)]
#[verifier::reject_recursive_types(K)]
pub struct RankedKey<S, K> { pub score: S, pub key: K }

#[verifier::external_body]
#[verifier::reject_recursive_types(S)]
#[verifier::reject_recursive_types(K)]
#[verifier::reject_recursive_types(R)]
pub struct Entries<S, K, R> { held: std::marker::PhantomData<(S, K, R)> }

#[verifier::external_body]
#[verifier::reject_recursive_types(S)]
#[verifier::reject_recursive_types(K)]
pub struct Places<S, K> { held: std::marker::PhantomData<(S, K)> }

pub open spec fn key_of<S, K>(rank: RankedKey<S, K>) -> K { rank.key }

pub uninterp spec fn order<S, K>() -> spec_fn(RankedKey<S, K>, RankedKey<S, K>) -> bool;

/// The ranks of the entries.
pub uninterp spec fn kept<S, K, R>(entries: Entries<S, K, R>) -> spec_fn(RankedKey<S, K>) -> bool;

pub uninterp spec fn number<S, K, R>(entries: Entries<S, K, R>) -> nat;

/// The last entry, where there is one.
pub uninterp spec fn greatest<S, K, R>(entries: Entries<S, K, R>) -> RankedKey<S, K>;

/// Where the entry of a key ranks.
pub uninterp spec fn placed_at<S, K>(places: Places<S, K>, key: K) -> Option<RankedKey<S, K>>;

pub axiom fn ordered<S, K>()
    ensures strict(order::<S, K>());

pub open spec fn is_last<S, K, R>(entries: Entries<S, K, R>) -> bool {
    &&& kept(entries)(greatest(entries))
    &&& forall|rank: RankedKey<S, K>| #[trigger] kept(entries)(rank)
        ==> rank == greatest(entries) || order::<S, K>()(rank, greatest(entries))
}

#[verifier::external_body]
pub fn no_entries<S: Ord, K: Ord, R>() -> (out: Entries<S, K, R>)
    ensures number(out) == 0, forall|rank: RankedKey<S, K>| !#[trigger] kept(out)(rank),
{ unimplemented!() }

#[verifier::external_body]
pub fn no_places<S, K: Ord>() -> (out: Places<S, K>)
    ensures forall|key: K| #[trigger] placed_at(out, key) is None,
{ unimplemented!() }

#[verifier::external_body]
pub fn precedes<S: Ord, K: Ord>(left: &RankedKey<S, K>, right: &RankedKey<S, K>) -> (out: bool)
    ensures out == order::<S, K>()(*left, *right),
{ unimplemented!() }

#[verifier::external_body]
pub fn len<S: Ord, K: Ord, R>(entries: &Entries<S, K, R>) -> (out: usize)
    ensures out == number(*entries),
{ unimplemented!() }

#[verifier::external_body]
pub fn last<S: Ord, K: Ord, R>(entries: &Entries<S, K, R>) -> (out: Option<&RankedKey<S, K>>)
    ensures
        out is None == (number(*entries) == 0),
        out matches Some(rank) ==> *rank == greatest(*entries) && is_last(*entries),
{ unimplemented!() }

#[verifier::external_body]
pub fn put<S: Ord, K: Ord, R>(entries: &mut Entries<S, K, R>, rank: RankedKey<S, K>, row: R, bytes: u64)
    requires !kept(*old(entries))(rank),
    ensures
        number(*final(entries)) == number(*old(entries)) + 1,
        forall|other: RankedKey<S, K>| #[trigger] kept(*final(entries))(other) == (other == rank || kept(*old(entries))(other)),
{ unimplemented!() }

#[verifier::external_body]
pub fn take<S: Ord, K: Ord, R>(entries: &mut Entries<S, K, R>, rank: &RankedKey<S, K>) -> (out: Option<u64>)
    ensures
        out is Some == kept(*old(entries))(*rank),
        number(*old(entries)) == number(*final(entries)) + (if out is Some { 1nat } else { 0 }),
        forall|other: RankedKey<S, K>| #[trigger] kept(*final(entries))(other) == (other != *rank && kept(*old(entries))(other)),
{ unimplemented!() }

#[verifier::external_body]
pub fn take_last<S: Ord, K: Ord, R>(entries: &mut Entries<S, K, R>) -> (out: Option<(RankedKey<S, K>, u64)>)
    ensures
        out is None == (number(*old(entries)) == 0),
        out is None ==> *final(entries) == *old(entries),
        out matches Some(entry) ==> entry.0 == greatest(*old(entries)) && is_last(*old(entries))
            && number(*old(entries)) == number(*final(entries)) + 1
            && forall|other: RankedKey<S, K>| #[trigger] kept(*final(entries))(other) == (other != entry.0 && kept(*old(entries))(other)),
{ unimplemented!() }

#[verifier::external_body]
pub fn score<'a, S, K: Ord>(places: &'a Places<S, K>, key: &K) -> (out: Option<&'a S>)
    ensures
        out is Some == placed_at(*places, *key) is Some,
        out matches Some(score) ==> placed_at(*places, *key) matches Some(rank) && rank.score == *score,
{ unimplemented!() }

#[verifier::external_body]
pub fn note<S: Clone, K: Ord + Clone>(places: &mut Places<S, K>, rank: &RankedKey<S, K>)
    ensures forall|key: K| #[trigger] placed_at(*final(places), key)
        == (if key == key_of(*rank) { Some(*rank) } else { placed_at(*old(places), key) }),
{ unimplemented!() }

#[verifier::external_body]
pub fn forget<S, K: Ord>(places: &mut Places<S, K>, rank: &RankedKey<S, K>)
    ensures forall|key: K| #[trigger] placed_at(*final(places), key)
        == (if key == key_of(*rank) { None } else { placed_at(*old(places), key) }),
{ unimplemented!() }

#[verifier::external_body]
pub fn recall<S, K: Ord + Clone>(places: &mut Places<S, K>, order: TopKOrder, key: &K) -> (out: Option<RankedKey<S, K>>)
    ensures
        out == placed_at(*old(places), *key),
        forall|other: K| #[trigger] placed_at(*final(places), other)
            == (if other == *key { None } else { placed_at(*old(places), other) }),
{ unimplemented!() }

}
