//! Continuations observed during one complete listing or erasure.
#![allow(unexpected_cfgs)]

use std::collections::BTreeSet;
#[cfg(verus_keep_ghost)]
use vstd::{
    laws_cmp::{obeys_cmp, obeys_cmp_deep_eq}, prelude::*, std_specs::btree::*, view::DeepView,
};

/// Opaque continuation token for unordered paged listing.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct ListContinuation(pub(super) String);

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ListContinuation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.text()))]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    /// Ordered providers resume strictly after the last emitted object or directory.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (rtdb_scalar::text_order::text_order(self.text(), name@) == std::cmp::Ordering::Less),
    ))]
    pub(crate) fn precedes(&self, name: &str) -> bool {
        #[cfg(verus_keep_ghost)]
        proof! { rtdb_scalar::text_order::texts_compare_by_their_bytes(); }
        matches!(self.as_str().cmp(name), std::cmp::Ordering::Less)
    }
}

/// All nonempty continuation tokens already consumed by one traversal.
///
/// It holds one token for each page that named another, so what it holds is bounded by the pages of the listing and not by its
/// entries, and it goes with the traversal. Comparing a token with the last one alone misses a provider that gives two tokens in turn.
pub struct ListingCursors {
    seen: BTreeSet<String>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl ListContinuation {
        pub closed spec fn text(&self) -> Seq<char> {
            self.0@
        }
    }

    impl ListingCursors {
        pub closed spec fn tokens(&self) -> Set<Seq<char>> {
            self.seen.deep_view()
        }

        pub closed spec fn valid(&self) -> bool {
            btree_set_inv(&self.seen)
        }
    }

    proof fn compare()
        ensures obeys_cmp::<String>(), obeys_cmp_deep_eq::<String>(),
    {
        rtdb_scalar::text_order::texts_are_ordered();
        reveal(vstd::laws_cmp::obeys_cmp_partial_ord);
        reveal(vstd::laws_cmp::obeys_cmp_ord);
        reveal(obeys_cmp_deep_eq);
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ListingCursors {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.valid(), out.tokens() == Set::<Seq<char>>::empty(),
    ))]
    fn default() -> Self {
        let seen = BTreeSet::new();
        #[cfg(verus_keep_ghost)]
        proof! { assert(seen.deep_view() =~= Set::<Seq<char>>::empty()); }
        Self { seen }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ListingCursors {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires old(self).valid(),
        ensures
            final(self).valid(),
            out == (next matches Some(token) ==> token.text().len() > 0 && !old(self).tokens().contains(token.text())),
            final(self).tokens() == match next {
                Some(token) if out => old(self).tokens().insert(token.text()),
                _ => old(self).tokens(),
            },
    ))]
    pub(super) fn accept(&mut self, next: Option<&ListContinuation>) -> bool {
        let Some(token) = next else { return true; };
        let token = token.as_str();
        if token.is_empty() { return false; }
        let value = token.to_owned();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = self.seen;
        }
        let added = self.seen.insert(value);
        #[cfg(verus_keep_ghost)]
        proof! {
            compare();
            lemma_btree_set_insert_ensures_if_obeys_cmp_deep_eq(&before, &self.seen, value, added);
            if !added { assert(self.seen.deep_view() =~= before.deep_view()); }
        }
        added
    }
}
