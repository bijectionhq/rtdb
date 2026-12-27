//! Which places a census group or a fork filter entry selects, and whether two selections share a place.
//!
//! [`Selector::admitted`] says which places a selector takes. `Selector::admits`, in the parent, asks the set of places by a
//! borrowed slice, and vstd says nothing of how a `Vec` lends its slice, so that one method has no contract.

#![allow(unexpected_cfgs)]

#[path = "selector_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod selector_step;

use std::collections::BTreeSet;

use super::place_step;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};

#[cfg(verus_keep_ghost)]
use crate::byte_order_keys::byte_strings_are_ordered;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, cmp::OrdSpec, iter::IteratorSpec}};

/// The most explicit places one selector names.
pub const MAX_SELECTOR_PLACES: usize = 64;

/// The most bytes of a place that a storage key holds.
const MAX_PLACE_BYTES: usize = 65535;

/// The places of one table a census group or a fork filter entry selects: a set of explicit places, or one place
/// family, which matches every place whose bytes up to the member separator ([`family_of`]) are the family.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(rename_all = "snake_case"))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Clone), external_derive(Serialize), external_derive(Deserialize)))]
pub enum Selector {
    Places(BTreeSet<Vec<u8>>),
    Family(Vec<u8>),
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {axiom_key_obeys_cmp_spec_meaning, axiom_spec_btree_set_len};

/// `family` is `place` up to its first zero byte.
pub open spec fn in_family(place: Seq<u8>, family: Seq<u8>) -> bool {
    &&& family.len() <= place.len()
    &&& forall|i: int| 0 <= i < family.len() ==> #[trigger] family[i] != 0 && place[i] == family[i]
    &&& family.len() < place.len() ==> place[family.len() as int] == 0
}

/// A place is in one family.
pub proof fn one_family(place: Seq<u8>, a: Seq<u8>, b: Seq<u8>)
    requires in_family(place, a), in_family(place, b),
    ensures a == b,
{
    if a.len() < b.len() {
        assert(b[a.len() as int] != 0);
    }
    if b.len() < a.len() {
        assert(a[b.len() as int] != 0);
    }
    assert forall|i: int| 0 <= i < a.len() implies a[i] == b[i] by {
        assert(place[i] == a[i] && place[i] == b[i]);
    }
    assert(a =~= b);
}

/// A walk of a set of places meets each of them.
pub open spec fn meets(all: Seq<&Vec<u8>>, places: Set<Vec<u8>>) -> bool {
    &&& forall|k: int| 0 <= k < all.len() ==> places.contains(*(#[trigger] all[k]))
    &&& forall|place: Vec<u8>| #[trigger] places.contains(place) ==> exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == place
}

proof fn a_walk_meets(all: Seq<&Vec<u8>>, places: Set<Vec<u8>>)
    requires all.unref().to_set() == places,
    ensures meets(all, places),
{
    all.unref().to_set_ensures();
    assert forall|k: int| 0 <= k < all.len() implies places.contains(*(#[trigger] all[k])) by {
        assert(all.unref()[k] == *all[k]);
        assert(all.unref().to_set().contains(all.unref()[k]));
    }
    assert forall|place: Vec<u8>| #[trigger] places.contains(place) implies
        exists|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == place by {
        assert(all.unref().contains(place));
        let k = choose|k: int| 0 <= k < all.unref().len() && all.unref()[k] == place;
        assert(*all[k] == place);
    }
}

/// The count in the header describes the whole set even while only its prefix has been written.
pub open spec fn digest_prefix(all: Seq<&Vec<u8>>, count: usize, end: int) -> Seq<u8>
    recommends 0 <= end <= all.len(),
    decreases end,
{
    if end <= 0 { place_step::header(Some(count)) }
    else { digest_prefix(all, count, end - 1) + place_step::framed(all[end - 1]@) }
}

pub open spec fn lists(all: Seq<&Vec<u8>>, places: Set<Vec<u8>>) -> bool {
    increasing_seq(all.unref()) && all.unref().to_set() == places
}

impl Selector {
    /// What the standard library keeps of every set that it makes.
    pub open spec fn kept(self) -> bool {
        match self {
            Self::Places(places) => btree_set_inv(&places),
            Self::Family(_) => true,
        }
    }

    /// It names between one and 64 places that a storage key can hold, or a family that a place can have.
    pub open spec fn lawful(self) -> bool {
        match self {
            Self::Places(places) => 1 <= places@.len() <= 64
                && forall|place: Vec<u8>| #[trigger] places@.contains(place) ==> place@.len() <= 65535,
            Self::Family(family) => family@.len() <= 65535 && !family@.contains(0u8),
        }
    }

    /// `place` is one of the selected places, or in the selected family.
    pub open spec fn admitted(self, place: Seq<u8>) -> bool {
        match self {
            Self::Places(places) => exists|chosen: Vec<u8>| #[trigger] places@.contains(chosen) && chosen@ == place,
            Self::Family(family) => in_family(place, family@),
        }
    }

    pub open spec fn digest(self, bytes: Seq<u8>) -> bool {
        match self {
            Self::Places(places) => exists|all: Seq<&Vec<u8>>| #[trigger] lists(all, places@)
                && bytes == digest_prefix(all, places@.len() as usize, all.len() as int),
            Self::Family(family) => bytes == place_step::header(None) + place_step::framed(family@),
        }
    }
}

}

/// The family a place belongs to: its bytes up to the member separator, a zero byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures in_family(place@, out@)))]
pub fn family_of(place: &[u8]) -> &[u8] {
    let end = selector_step::family_end(place);
    let family = &place[..end];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(family@ =~= place@.subrange(0, end as int));
        assert forall|i: int| 0 <= i < family@.len() implies #[trigger] family@[i] != 0 && place@[i] == family@[i] by {
            assert(place@[i] != 0);
        }
    }
    family
}

/// Whether two sets name one place.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_set_wf(left) && btree_set_inv(right) ==> out == (exists|a: Vec<u8>, b: Vec<u8>|
        #[trigger] left@.contains(a) && #[trigger] right@.contains(b) && a@ == b@),
))]
fn share_a_place(left: &BTreeSet<Vec<u8>>, right: &BTreeSet<Vec<u8>>) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { byte_strings_are_ordered(); }
    let entries = left.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
        let ghost sound = btree_set_wf(left) && btree_set_inv(right);
    }
    #[cfg(verus_keep_ghost)]
    proof! { if btree_set_wf(left) { a_walk_meets(all, left@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            sound == (btree_set_wf(left) && btree_set_inv(right)),
            sound ==> meets(all, left@),
            sound ==> forall|k: int, b: Vec<u8>| 0 <= k < iter.index@ && #[trigger] right@.contains(b) ==> (#[trigger] all[k])@ != b@,
    ))]
    for place in entries {
        let held = right.contains(place);
        #[cfg(verus_keep_ghost)]
        proof! {
            byte_strings_are_ordered();
            broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
            if sound {
                assert(*all[iter.index@ as int] == *place);
                assert(held == (exists|b: Vec<u8>| #[trigger] right@.contains(b) && place@ == b@));
            }
        }
        if held {
            return true;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if sound {
            assert forall|a: Vec<u8>, b: Vec<u8>| #[trigger] left@.contains(a) && #[trigger] right@.contains(b) implies a@ != b@ by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == a;
                assert(all[k]@ != b@);
            }
        }
    }
    false
}

/// Whether one of `places` is in `family`.
#[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    btree_set_wf(places) ==> out == (exists|place: Vec<u8>| #[trigger] places@.contains(place) && in_family(place@, family@)),
))]
fn has_a_member(places: &BTreeSet<Vec<u8>>, family: &[u8]) -> bool {
    #[cfg(verus_keep_ghost)]
    proof! { byte_strings_are_ordered(); }
    let entries = places.iter();
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all = entries.remaining();
        let ghost sound = btree_set_wf(places);
    }
    #[cfg(verus_keep_ghost)]
    proof! { if sound { a_walk_meets(all, places@); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
        invariant
            iter.seq() == all,
            sound == btree_set_wf(places),
            sound ==> meets(all, places@),
            forall|k: int| 0 <= k < iter.index@ ==> !in_family((#[trigger] all[k])@, family@),
    ))]
    for place in entries {
        let own = family_of(place.as_slice());
        let member = selector_step::same_family(own, family);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(*all[iter.index@ as int] == *place);
            if in_family(place@, family@) { one_family(place@, own@, family@); }
            assert(member == in_family(place@, family@));
            if member && sound { assert(places@.contains(*place)); }
        }
        if member {
            return true;
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        if sound {
            assert forall|place: Vec<u8>| #[trigger] places@.contains(place) implies !in_family(place@, family@) by {
                let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == place;
                assert(!in_family(all[k]@, family@));
            }
        }
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Selector {
    /// The selector's canonical digest input starts with a tag byte (0 for places, 1 for a family).
    /// A set carries its count and each place in ascending order.
    /// Each byte string carries its length, with all counts and lengths big-endian u64.
    #[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.kept() ==> self.digest(out@)))]
    pub fn digest_bytes(&self) -> Vec<u8> {
        match self {
            Self::Places(places) => {
                #[cfg(verus_keep_ghost)]
                proof! { byte_strings_are_ordered(); }
                let count = places.len();
                let mut bytes = place_step::digest_header(Some(count));
                let entries = places.iter();
                #[cfg(verus_keep_ghost)]
                proof_decl! { let ghost all = entries.remaining(); }
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
                    assert(vstd::laws_cmp::obeys_cmp::<&Vec<u8>>());
                    axiom_increasing_seq_meaning::<&Vec<u8>>(all);
                    axiom_increasing_seq_meaning::<Vec<u8>>(all.unref());
                    if self.kept() {
                        assert(increasing_seq(all));
                        assert forall|i: int, j: int| 0 <= i < j < all.unref().len() implies all.unref()[i].cmp_spec(&all.unref()[j]) is Less by {
                            assert(<&Vec<u8> as OrdSpec>::cmp_spec(&all[i], &all[j]) is Less);
                        }
                        assert(increasing_seq(all.unref()));
                    }
                }
                #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
                    invariant
                        *self == Selector::Places(*places),
                        iter.seq() == all,
                        self.kept() ==> count == places@.len() && lists(all, places@),
                        bytes@ == digest_prefix(all, count, iter.index@ as int),
                ))]
                for place in entries {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(*all[iter.index@ as int] == *place);
                        assert(digest_prefix(all, count, iter.index@ as int + 1) == bytes@ + place_step::framed(place@));
                    }
                    place_step::append_field(&mut bytes, place.as_slice());
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    if self.kept() {
                        assert(lists(all, places@));
                        assert(bytes@ == digest_prefix(all, places@.len() as usize, all.len() as int));
                        assert(self.digest(bytes@));
                    }
                }
                bytes
            }
            Self::Family(family) => {
                let mut bytes = place_step::digest_header(None);
                place_step::append_field(&mut bytes, family.as_slice());
                bytes
            }
        }
    }

    /// Refuses an empty or oversized place set, a place or family no storage key can hold, and a family holding the
    /// member separator, which no place's family can equal.
    #[cfg_attr(verus_keep_ghost, verifier::exec_allows_no_decreases_clause)]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.kept() ==> (out is Ok <==> self.lawful())))]
    pub fn check(&self) -> Result<(), &'static str> {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_are_ordered(); }
        match self {
            Self::Places(places) => {
                let count = places.len();
                if selector_step::invalid_count(count, count > MAX_SELECTOR_PLACES) {
                    return Err("A selector names between one and 64 places");
                }
                let entries = places.iter();
                #[cfg(verus_keep_ghost)]
                proof_decl! {
                    let ghost all = entries.remaining();
                    let ghost sound = btree_set_wf(places);
                }
                #[cfg(verus_keep_ghost)]
                proof! { if sound { a_walk_meets(all, places@); } }
                #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
                    invariant
                        iter.seq() == all,
                        sound == btree_set_wf(places),
                        *self == Selector::Places(*places),
                        sound ==> meets(all, places@),
                        forall|k: int| 0 <= k < iter.index@ ==> (#[trigger] all[k])@.len() <= 65535,
                ))]
                for place in entries {
                    if !selector_step::fits(place.len(), MAX_PLACE_BYTES) {
                        #[cfg(verus_keep_ghost)]
                        proof! {
                            assert(*all[iter.index@ as int] == *place);
                            if sound { assert(places@.contains(*place)); }
                        }
                        return Err("A selected place is too long");
                    }
                }
                #[cfg(verus_keep_ghost)]
                proof! {
                    if sound {
                        assert forall|place: Vec<u8>| #[trigger] places@.contains(place) implies place@.len() <= 65535 by {
                            let k = choose|k: int| 0 <= k < all.len() && *(#[trigger] all[k]) == place;
                            assert(all[k]@.len() <= 65535);
                        }
                    }
                }
                Ok(())
            }
            Self::Family(family) => selector_step::check_family(family.as_slice(), MAX_PLACE_BYTES),
        }
    }

    /// Whether some place is admitted by both selectors. Two equal families that no place can have answer yes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.kept() && other.kept() && !out ==>
            forall|place: Seq<u8>| !(#[trigger] self.admitted(place) && #[trigger] other.admitted(place)),
        self.kept() && other.kept() && self.lawful() && other.lawful() && out ==>
            exists|place: Seq<u8>| #[trigger] self.admitted(place) && #[trigger] other.admitted(place),
    ))]
    pub fn overlaps(&self, other: &Self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { byte_strings_are_ordered(); }
        match self {
            Self::Places(left) => match other {
                Self::Places(right) => {
                    let out = share_a_place(left, right);
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        if self.kept() && other.kept() && out {
                            let (a, b) = choose|a: Vec<u8>, b: Vec<u8>|
                                #[trigger] left@.contains(a) && #[trigger] right@.contains(b) && a@ == b@;
                            assert(self.admitted(a@) && other.admitted(a@));
                        }
                    }
                    out
                }
                Self::Family(family) => {
                    let out = has_a_member(left, family.as_slice());
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        if self.kept() && out {
                            let a = choose|a: Vec<u8>| #[trigger] left@.contains(a) && in_family(a@, family@);
                            assert(self.admitted(a@) && other.admitted(a@));
                        }
                    }
                    out
                }
            },
            Self::Family(family) => match other {
                Self::Places(right) => {
                    let out = has_a_member(right, family.as_slice());
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        if other.kept() && out {
                            let b = choose|b: Vec<u8>| #[trigger] right@.contains(b) && in_family(b@, family@);
                            assert(self.admitted(b@) && other.admitted(b@));
                        }
                    }
                    out
                }
                Self::Family(named) => {
                    let out = selector_step::same_family(family.as_slice(), named.as_slice());
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        if out && self.lawful() {
                            assert forall|i: int| 0 <= i < family@.len() implies #[trigger] family@[i] != 0 by {
                                if family@[i] == 0 { assert(family@.contains(0u8)); }
                            }
                            assert(self.admitted(family@) && other.admitted(family@));
                        }
                        if !out {
                            assert forall|place: Seq<u8>| !(#[trigger] self.admitted(place) && #[trigger] other.admitted(place)) by {
                                if self.admitted(place) && other.admitted(place) { one_family(place, family@, named@); }
                            }
                        }
                    }
                    out
                }
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Selector, family_of};

    #[test]
    fn family_matches_only_the_complete_prefix_before_the_first_separator() {
        let place = vec![1, 2, 0, 3, 0];
        assert_eq!(family_of(&place), &[1, 2]);
        let places = Selector::Places([place].into());
        for (other, expected) in [
            (Selector::Family(vec![1, 2]), true),
            (Selector::Family(vec![1]), false),
            (Selector::Family(vec![1, 3]), false),
            (Selector::Places([vec![1, 2, 0, 3], vec![1, 2, 0, 3, 0]].into()), true),
            (Selector::Places([vec![1, 2, 0, 3]].into()), false),
        ] {
            assert!(other.check().is_ok());
            assert_eq!(places.overlaps(&other), expected);
            assert_eq!(other.overlaps(&places), expected);
        }
        assert!(Selector::Family(vec![1, 2, 0]).check().is_err());
        assert!(Selector::Family(Vec::new()).check().is_ok());
    }
}
