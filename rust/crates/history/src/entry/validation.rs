//! Admission is a single pass in section order. The borrowed set
//! decides only whether a family has already occurred.

#![allow(unexpected_cfgs)]

use super::placement::Entry;
use rtdb_storage_encoding::schema::Framed;
use std::collections::BTreeSet;
#[cfg(verus_keep_ghost)]
use super::placement::{admitted, lookup};
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_deep_eq}, prelude::*, std_specs::btree::*, view::DeepView,
};

pub(super) enum Invalid {
    Empty,
    Retired,
    Duplicate,
}

pub(super) const SLICED: &str = "rtdb.fold.SlicedDefinitions";
pub(super) const SLICED_SNAPSHOT: &str = "rtdb.fold.SlicedDefinitionsSnapshot";
pub(super) const TENANCY: &str = "rtdb.fold.TenancyEdits";
pub(super) const TENANCY_SNAPSHOT: &str = "rtdb.fold.TenancySnapshot";

#[cfg(verus_keep_ghost)]
verus! {
    pub(super) open spec fn retired(key: Seq<char>) -> bool {
        key == SLICED@ || key == SLICED_SNAPSHOT@ || key == TENANCY@ || key == TENANCY_SNAPSHOT@
    }

    pub(super) open spec fn accepts() -> spec_fn(Seq<char>) -> bool {
        |key: Seq<char>| key.len() > 0 && !retired(key)
    }

    pub(super) open spec fn refusal(xs: Seq<Framed>, i: int, why: Invalid, key: Seq<char>) -> bool {
        &&& 0 <= i < xs.len()
        &&& xs[i].fields().0 == key
        &&& admitted(xs.take(i), accepts())
        &&& match why {
            Invalid::Empty => key.len() == 0,
            Invalid::Retired => key.len() > 0 && retired(key),
            Invalid::Duplicate => accepts()(key) && lookup(xs.take(i), key) is Some,
        }
    }

    proof fn first(xs: Seq<Framed>, i: int, why: Invalid, key: Seq<char>)
        requires refusal(xs, i, why, key),
        ensures !admitted(xs, accepts()),
        decreases xs.len(),
    {
        reveal(admitted);
        if i + 1 == xs.len() {
            assert(xs.take(i) =~= xs.drop_last());
        } else {
            assert(xs.drop_last().take(i) =~= xs.take(i));
            first(xs.drop_last(), i, why, key);
        }
    }

    proof fn names_compare()
        ensures obeys_cmp::<&str>(), obeys_cmp_deep_eq::<&str>(),
    {
        rtdb_scalar::text_order::texts_are_ordered();
        reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
        reveal(vstd::laws_cmp::obeys_cmp_ord);
        reveal(obeys_cmp_deep_eq);
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Entry {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Ok) == admitted(sections@, accepts()),
            out matches Ok(entry) ==> entry.frames() == sections@,
            out matches Err((slot, why, frame)) ==> refusal(sections@, slot as int, why, frame.fields().0)
                && frame == sections@[slot as int],
    ))]
    pub(super) fn checked(sections: Vec<Framed>) -> Result<Self, (usize, Invalid, Framed)> {
        let mut families = BTreeSet::new();
        let mut i = 0;
        #[cfg(verus_keep_ghost)]
        proof! {
            names_compare();
            assert(families.deep_view() =~= Set::<Seq<char>>::empty());
            assert(admitted(sections@.take(0), accepts())) by { reveal(admitted); }
            assert forall|k: Seq<char>| #[trigger] lookup(sections@.take(0), k) == None by {
                reveal(lookup);
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= sections.len(), admitted(sections@.take(i as int), accepts()),
                btree_set_inv(&families), obeys_cmp::<&str>(), obeys_cmp_deep_eq::<&str>(),
                forall|key: Seq<char>| #[trigger] families.deep_view().contains(key) ==
                    (lookup(sections@.take(i as int), key) is Some),
            decreases sections.len() - i,
        ))]
        while i < sections.len() {
            let key = sections[i].family();
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = families; }
            let why = if key.is_empty() { Some(Invalid::Empty) }
            else if key == SLICED || key == SLICED_SNAPSHOT || key == TENANCY || key == TENANCY_SNAPSHOT {
                Some(Invalid::Retired)
            } else if !families.insert(key) { Some(Invalid::Duplicate) }
            else { None };
            if let Some(bad) = why {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(refusal(sections@, i as int, bad, key@));
                    first(sections@, i as int, bad, key@);
                }
                let mut rejected = sections;
                return Err((i, bad, rejected.swap_remove(i)));
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                lemma_btree_set_insert_ensures_if_obeys_cmp_deep_eq(&before, &families, key, true);
                let more = sections@.take(i + 1);
                assert(more.last() == sections@[i as int]);
                assert(more.drop_last() =~= sections@.take(i as int));
                assert(admitted(more, accepts())) by { reveal(admitted); }
                assert forall|k: Seq<char>| #[trigger] families.deep_view().contains(k) ==
                    (lookup(more, k) is Some) by {
                    reveal(lookup);
                    assert(before.deep_view().contains(k) ==
                        (lookup(sections@.take(i as int), k) is Some));
                }
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(sections@.take(i as int) =~= sections@); }
        let entry = Self { sections };
        #[cfg(verus_keep_ghost)]
        proof! { entry.as_frames(); }
        Ok(entry)
    }
}
