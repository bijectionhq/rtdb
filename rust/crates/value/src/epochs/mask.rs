//! The epochs that a committed change advances: the intrinsic ones, and by its name each domain that it reaches.
//!
//! `verification/verus/epoch_mask` mounts this file.

#![allow(unexpected_cfgs)]

use super::advance_step::DomainAdvance;
#[cfg(verus_keep_ghost)]
use super::advance_step::reaches;
use crate::domain::DomainName;
#[cfg(verus_keep_ghost)]
use crate::{comparison::same, domain::names_are_ordered, text_order::two_texts};
use std::collections::BTreeMap;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::btree::*};

/// The epochs a committed change advances.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct StructuralMask {
    pub(super) catalog: bool,
    pub(super) erasure: bool,
    pub(super) domains: BTreeMap<DomainName, DomainAdvance>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// What `map` holds under `name`.
pub open spec fn under<V>(map: Map<DomainName, V>, name: Seq<char>) -> Option<V> {
    if exists|key: DomainName| #[trigger] map.contains_key(key) && key.text() == name {
        Some(map[choose|key: DomainName| #[trigger] map.contains_key(key) && key.text() == name])
    } else {
        None
    }
}

/// No two keys have one name.
pub open spec fn one_each<V>(map: Map<DomainName, V>) -> bool {
    forall|a: DomainName, b: DomainName|
        #[trigger] map.contains_key(a) && #[trigger] map.contains_key(b) && a.text() == b.text() ==> a == b
}

proof fn names_differ<V>(map: &BTreeMap<DomainName, V>)
    requires btree_map_inv(map),
    ensures one_each(map@),
{
    assert forall|a: DomainName, b: DomainName|
        #[trigger] map@.contains_key(a) && #[trigger] map@.contains_key(b) && a.text() == b.text() implies a == b by {
        two_texts(a.text(), b.text());
        assert(same(a, b));
    }
}

proof fn entry<V>(map: Map<DomainName, V>, key: DomainName)
    requires one_each(map), map.contains_key(key),
    ensures under(map, key.text()) == Some(map[key]),
{
    let found = choose|held: DomainName| #[trigger] map.contains_key(held) && held.text() == key.text();
    assert(map.contains_key(found) && found.text() == key.text());
}

/// A write under one name changes what is held under that name alone.
proof fn written<V>(map: Map<DomainName, V>, key: DomainName, value: V)
    requires
        one_each(map),
        map.contains_key(key) || forall|held: DomainName| #[trigger] map.contains_key(held) ==> held.text() != key.text(),
    ensures
        one_each(map.insert(key, value)),
        under(map.insert(key, value), key.text()) == Some(value),
        forall|name: Seq<char>| name != key.text() ==> #[trigger] under(map.insert(key, value), name) == under(map, name),
{
    let next = map.insert(key, value);
    assert forall|a: DomainName, b: DomainName|
        #[trigger] next.contains_key(a) && #[trigger] next.contains_key(b) && a.text() == b.text() implies a == b by {
        assert(a == key || map.contains_key(a));
        assert(b == key || map.contains_key(b));
    }
    assert(next.contains_key(key));
    entry(next, key);
    assert forall|name: Seq<char>| name != key.text() implies #[trigger] under(next, name) == under(map, name) by {
        if exists|held: DomainName| #[trigger] map.contains_key(held) && held.text() == name {
            let held = choose|held: DomainName| #[trigger] map.contains_key(held) && held.text() == name;
            entry(map, held);
            assert(next.contains_key(held));
            entry(next, held);
        } else if exists|held: DomainName| #[trigger] next.contains_key(held) && held.text() == name {
            let held = choose|held: DomainName| #[trigger] next.contains_key(held) && held.text() == name;
            assert(map.contains_key(held));
        }
    }
}

impl StructuralMask {
    /// The map of the domains was built under the order of the names.
    pub closed spec fn stands(self) -> bool { btree_map_inv(&self.domains) }

    pub closed spec fn moves_catalog(self) -> bool { self.catalog }

    pub closed spec fn moves_erasure(self) -> bool { self.erasure }

    /// The advance of the domain `name`.
    pub closed spec fn advances(self, name: Seq<char>) -> Option<DomainAdvance> { under(self.domains@, name) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StructuralMask {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.moves_catalog() == catalog, out.moves_erasure() == erasure,
        btree_map_inv(&domains) ==> out.stands(),
        forall|name: Seq<char>| #[trigger] out.advances(name) == under(domains@, name),
    ))]
    pub fn new(catalog: bool, erasure: bool, domains: BTreeMap<DomainName, DomainAdvance>) -> Self { Self { catalog, erasure, domains } }

    /// The advance of `name` alone.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.stands(), !out.moves_catalog(), !out.moves_erasure(),
        out.advances(name.text()) == Some(advance),
        forall|other: Seq<char>| other != name.text() ==> #[trigger] out.advances(other) is None,
    ))]
    pub fn domain(name: DomainName, advance: DomainAdvance) -> Self {
        let mut domains = BTreeMap::new();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost named = name;
            let ghost none = domains@;
        }
        #[cfg(verus_keep_ghost)]
        proof! { names_are_ordered(); }
        let _none = domains.insert(name, advance);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(domains@ == none.insert(named, advance));
            written(none, named, advance);
        }
        Self { catalog: false, erasure: false, domains }
    }

    /// Adds the advance of `name` by `advance`.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires old(self).stands(),
        ensures
            final(self).stands(),
            final(self).moves_catalog() == old(self).moves_catalog(),
            final(self).moves_erasure() == old(self).moves_erasure(),
            forall|other: Seq<char>| other != name.text() ==>
                #[trigger] final(self).advances(other) == old(self).advances(other),
            forall|at: u8| at < 64 ==> (#[trigger] reaches(final(self).advances(name.text()), at)
                <==> reaches(old(self).advances(name.text()), at) || reaches(Some(advance), at)),
    ))]
    pub fn add(&mut self, name: &DomainName, advance: DomainAdvance) {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost was = self.domains@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use vstd::laws_cmp::lemma_ref_obeys_cmp_spec;
            names_are_ordered();
            names_differ(&self.domains);
            assert(vstd::laws_cmp::obeys_cmp::<&DomainName>());
        }
        if let Some(folded) = self.domains.get_mut(name) {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = *folded; }
            let joined = (*folded).union(advance);
            *folded = joined;
            #[cfg(verus_keep_ghost)]
            proof! {
                let key = choose|key: DomainName| #[trigger] was.contains_key(key) && same(*name, key)
                    && was[key] == held && self.domains@ == was.insert(key, joined);
                assert(was.contains_key(key) && same(*name, key) && was[key] == held && self.domains@ == was.insert(key, joined));
                two_texts(name.text(), key.text());
                entry(was, key);
                written(was, key, joined);
            }
            return;
        }
        let _none = self.domains.insert(name.clone(), advance);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|key: DomainName| #[trigger] was.contains_key(key) implies key.text() != name.text() by {
                assert(!same(*name, key));
                two_texts(name.text(), key.text());
            }
            assert(self.domains@ == was.insert(*name, advance));
            written(was, *name, advance);
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out <==> !self.moves_catalog() && !self.moves_erasure() && forall|name: Seq<char>| #[trigger] self.advances(name) is None,
    ))]
    pub fn is_empty(&self) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! {
            if forall|name: Seq<char>| #[trigger] self.advances(name) is None {
                assert forall|key: DomainName| !(#[trigger] self.domains@.contains_key(key)) by {
                    if self.domains@.contains_key(key) { assert(self.advances(key.text()) is Some); }
                }
                assert(self.domains@ =~= Map::empty());
            }
        }
        !self.catalog && !self.erasure && self.domains.is_empty()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.moves_catalog()))]
    pub fn catalog(&self) -> bool { self.catalog }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.moves_erasure()))]
    pub fn erasure(&self) -> bool { self.erasure }
}
