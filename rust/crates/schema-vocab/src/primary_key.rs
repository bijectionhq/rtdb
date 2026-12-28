//! A primary key is a nonempty ordered subset of a declared schema.

#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_deep_eq}, prelude::*, std_specs::btree::*, view::DeepView,
};

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn earlier(columns: Seq<String>, end: int, name: Seq<char>) -> bool {
    exists|i: int| 0 <= i < end && (#[trigger] columns[i])@ == name
}

/// The caller determines which names are eligible in its schema.
pub open spec fn answered<F: Fn(&str) -> bool>(declared: F, name: Seq<char>, answer: bool) -> bool {
    exists|s: &str| s@ == name && #[trigger] call_ensures(declared, (s,), answer)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires forall|s: &str| #[trigger] call_requires(declared, (s,)),
    ensures
        out ==> columns@.len() > 0,
        out ==> forall|i: int| 0 <= i < columns@.len() ==>
            answered(declared, (#[trigger] columns@[i])@, true) && !earlier(columns@, i, columns@[i]@),
        !out ==> columns@.len() == 0 || exists|i: int| 0 <= i < columns@.len() &&
            (answered(declared, (#[trigger] columns@[i])@, false) || earlier(columns@, i, columns@[i]@)),
))]
pub fn valid<F: Fn(&str) -> bool>(columns: &[String], declared: F) -> bool {
    if columns.is_empty() { return false; }
    let mut seen = BTreeSet::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        rtdb_scalar::text_order::texts_are_ordered();
        reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
        reveal(vstd::laws_cmp::obeys_cmp_ord);
        reveal(obeys_cmp_deep_eq);
        assert(obeys_cmp_deep_eq::<&str>());
        assert(seen.deep_view() =~= Set::<Seq<char>>::empty());
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            0 < columns@.len(), at <= columns@.len(),
            forall|s: &str| #[trigger] call_requires(declared, (s,)),
            btree_set_inv(&seen), obeys_cmp::<&str>(), obeys_cmp_deep_eq::<&str>(),
            forall|name: Seq<char>| #[trigger] seen.deep_view().contains(name) == earlier(columns@, at as int, name),
            forall|i: int| 0 <= i < at ==>
                answered(declared, (#[trigger] columns@[i])@, true) && !earlier(columns@, i, columns@[i]@),
        decreases columns@.len() - at,
    ))]
    while at < columns.len() {
        let name = columns[at].as_str();
        let eligible = declared(name);
        #[cfg(verus_keep_ghost)]
        proof! { assert(answered(declared, columns@[at as int]@, eligible)); }
        if !eligible { return false; }

        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = seen; }
        let fresh = seen.insert(name);
        #[cfg(verus_keep_ghost)]
        proof! {
            lemma_btree_set_insert_ensures_if_obeys_cmp_deep_eq(&before, &seen, name, fresh);
            assert(fresh == !earlier(columns@, at as int, name@));
            assert forall|key: Seq<char>| #[trigger] seen.deep_view().contains(key) == earlier(columns@, at + 1, key) by {
                assert(before.deep_view().contains(key) == earlier(columns@, at as int, key));
                if earlier(columns@, at + 1, key) {
                    let i = choose|i: int| 0 <= i < at + 1 && (#[trigger] columns@[i])@ == key;
                    if i < at { assert(earlier(columns@, at as int, key)); }
                } else if earlier(columns@, at as int, key) {
                    let i = choose|i: int| 0 <= i < at && (#[trigger] columns@[i])@ == key;
                    assert(0 <= i < at + 1 && columns@[i]@ == key);
                }
            }
        }
        if !fresh { return false; }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::valid;
    use std::cell::RefCell;

    #[test]
    fn only_nonempty_keys_with_distinct_declared_names_are_valid() {
        let declared = |name: &str| matches!(name, "tenant" | "id");
        assert!(!valid(&[], declared));
        assert!(valid(&["id".into()], declared));
        assert!(valid(&["tenant".into(), "id".into()], declared));
        assert!(!valid(&["tenant".into(), "other".into()], declared));
        assert!(!valid(&["tenant".into(), "id".into(), "tenant".into()], declared));
    }

    #[test]
    fn declaration_checks_stop_at_the_first_invalid_component() {
        for second in ["unknown", "id"] {
            let asked = RefCell::new(Vec::new());
            assert!(!valid(&["id".into(), second.into(), "later".into()], |name| {
                asked.borrow_mut().push(name.to_owned());
                name != "unknown"
            }));
            assert_eq!(asked.into_inner(), ["id", second]);
        }
    }
}
