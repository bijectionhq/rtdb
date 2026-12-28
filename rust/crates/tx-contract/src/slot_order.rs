//! Compare the same namespace and complete ledger word used to match a receipt.
//! The absence of a namespace sorts before every 32-byte namespace.

#![allow(unexpected_cfgs)]

#[path = "slot_order_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_order_step;

use std::cmp::Ordering;

use {rtdb_scalar::lex, rtdb_domain::retry_identity::same_slot};

use super::identity::TxKey;

#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::*, laws_eq::*, prelude::*,
    std_specs::cmp::{OrdSpecImpl, PartialEqSpecImpl, PartialOrdSpecImpl},
};

impl PartialEq for TxKey {
    fn eq(&self, other: &Self) -> bool {
        let comparable = slot_order_step::may_match(
            self.namespace.is_some(), other.namespace.is_some(),
            self.key.as_bytes().len(), other.key.as_bytes().len(),
        );
        comparable && same_slot(self.key.as_bytes(), self.namespace, other.key.as_bytes(), other.namespace)
    }
}

impl Eq for TxKey {}

impl PartialOrd for TxKey {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TxKey {
    fn cmp(&self, other: &Self) -> Ordering {
        #[cfg(verus_keep_ghost)]
        proof! {
            scope_injective(*self, *other);
            if self.namespace is None || other.namespace is None {
                lex::first_difference(namespace(*self), namespace(*other), 0);
                lex::first_difference(namespace(*other), namespace(*self), 0);
            }
        }
        let order = match slot_order_step::scope_order(self.namespace.is_some(), other.namespace.is_some()) {
            Some(order) => order,
            None => lex::compare(scope(self), scope(other)),
        };
        if slot_order_step::needs_word(order) {
            lex::compare(self.key.as_bytes(), other.key.as_bytes())
        } else {
            order
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == namespace(*key)))]
fn scope(key: &TxKey) -> &[u8] {
    match &key.namespace {
        Some(named) => slot_order_step::named_bytes(named),
        None => &[],
    }
}

#[cfg(verus_keep_ghost)]
verus! {

impl DeepView for TxKey {
    type V = (Option<[u8; 32]>, Seq<u8>);
    open spec fn deep_view(&self) -> Self::V {
        (self.namespace, self.key.wire())
    }
}

pub open spec fn namespace(key: TxKey) -> Seq<u8> {
    match key.namespace {
        Some(named) => named@,
        None => Seq::empty(),
    }
}

proof fn scope_injective(a: TxKey, b: TxKey)
    ensures (namespace(a) == namespace(b)) == (a.namespace == b.namespace),
{
    match (a.namespace, b.namespace) {
        (Some(x), Some(y)) => { if x@ == y@ { assert(x =~= y); } },
        (Some(x), None) => { assert(x@.len() == 32); },
        (None, Some(y)) => { assert(y@.len() == 32); },
        (None, None) => {},
    }
}

pub open spec fn before(a: TxKey, b: TxKey) -> bool {
    lex::before(namespace(a), namespace(b))
        || (a.namespace == b.namespace && lex::before(a.key.wire(), b.key.wire()))
}

pub open spec fn compare(a: TxKey, b: TxKey) -> Ordering {
    if a.deep_view() == b.deep_view() { Ordering::Equal }
    else if before(a, b) { Ordering::Less }
    else { Ordering::Greater }
}

impl PartialEqSpecImpl for TxKey {
    open spec fn obeys_eq_spec() -> bool { true }
    open spec fn eq_spec(&self, other: &Self) -> bool {
        self.deep_view() == other.deep_view()
    }
}

impl PartialOrdSpecImpl for TxKey {
    open spec fn obeys_partial_cmp_spec() -> bool { true }
    open spec fn partial_cmp_spec(&self, other: &Self) -> Option<Ordering> {
        Some(compare(*self, *other))
    }
}

impl OrdSpecImpl for TxKey {
    open spec fn obeys_cmp_spec() -> bool { true }
    open spec fn cmp_spec(&self, other: &Self) -> Ordering {
        compare(*self, *other)
    }
}

proof fn trichotomy(a: TxKey, b: TxKey)
    ensures
        (compare(a, b) == Ordering::Less) == before(a, b),
        (compare(a, b) == Ordering::Less) == (compare(b, a) == Ordering::Greater),
{
    scope_injective(a, b);
    lex::order(namespace(a), namespace(b));
    lex::order(a.key.wire(), b.key.wire());
}

proof fn transitive(a: TxKey, b: TxKey, c: TxKey)
    requires before(a, b), before(b, c),
    ensures before(a, c),
{
    if a.namespace == b.namespace && b.namespace == c.namespace {
        lex::order(namespace(a), namespace(a));
        lex::transitive(a.key.wire(), b.key.wire(), c.key.wire());
    } else if a.namespace != b.namespace && b.namespace != c.namespace {
        lex::transitive(namespace(a), namespace(b), namespace(c));
    }
}

impl TxKey {
    pub proof fn ordered_slots()
        ensures
            obeys_cmp::<TxKey>(),
            obeys_cmp_deep_eq::<TxKey>(),
    {
        reveal(obeys_eq_spec_properties);
        reveal(obeys_partial_cmp_spec_properties);
        reveal(obeys_cmp_partial_ord);
        reveal(obeys_cmp_ord);
        assert forall|a: TxKey, b: TxKey| (#[trigger] compare(a, b) == Ordering::Less)
            == (compare(b, a) == Ordering::Greater) by {
            trichotomy(a, b);
        }
        assert forall|a: TxKey, b: TxKey, c: TxKey|
            compare(a, b) == Ordering::Less && #[trigger] compare(b, c) == Ordering::Less
            implies #[trigger] compare(a, c) == Ordering::Less by {
            transitive(a, b, c);
            trichotomy(a, c);
        }
    }
}

}

#[test]
fn retry_slots_follow_namespace_then_the_complete_ledger_word() {
    use {rtdb_domain::retry_identity::RetryIdentity, rtdb_value::timestamp::Timestamp};
    use std::collections::BTreeSet;

    let mut keys = BTreeSet::new();
    let mut later = [0; 32];
    later[31] = 1;
    let words = [
        RetryIdentity::perpetual([1; 16]).unwrap(),
        RetryIdentity::perpetual([1; 17]).unwrap(),
        RetryIdentity::bounded(Timestamp(0), [1; 16]).unwrap(),
        RetryIdentity::bounded(Timestamp(1), [1; 16]).unwrap(),
    ];
    for namespace in [None, Some([0; 32]), Some(later)] {
        for word in &words {
            let slot = TxKey { namespace, key: word.clone() };
            for earlier in &keys {
                assert!(earlier < &slot);
                assert_ne!(earlier, &slot);
            }
            assert!(keys.insert(slot.clone()));
            assert!(!keys.insert(slot));
        }
    }
    assert_eq!(keys.len(), 12);
}
