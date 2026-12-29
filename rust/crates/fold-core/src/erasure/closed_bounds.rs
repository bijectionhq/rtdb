//! Which receipts the erases of a table close: under each row and under the table, the version that every closed receipt lies
//! below.
//!
//! A receipt can hold values of the rows that it read. One that was recorded before an erase of such a row must not be shown
//! again. So the walk over the erases may pass over none of them, and a bound that no erase gave would withhold an answer that
//! still stands. The contract of [`ClosedDependencies::close`] says that neither happens.
//!
//! Verus area `closed_bounds`.
#![allow(unexpected_cfgs)]

use std::collections::BTreeMap;

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::{btree::*, iter::IteratorSpec}};

use super::{bind_step::{LedgerBoundary, LedgerTarget, Standing, lies_in}, join_step::{further, note}, mark_step::EraseMark};
#[cfg(verus_keep_ghost)]
use super::{join_step::{at, met, one_more_is_met, pairs_walk, sound, walks}, posting_step::decided_here};

/// Each bound is a version of the receiving history: receipts below it are closed. A history orders its receipts by
/// version alone, since a member may decide after an erase's admission time and before it reflects the erase.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct ClosedDependencies {
    /// The bound of the latest erase, whatever it named.
    pub(super) any: u64,
    /// The rows the erases named and the tables those rows lie in, each by its entry's digest.
    pub(super) named: BTreeMap<[u8; 32], u64>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for ClosedDependencies {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.any == 0, out.named@ == Map::<[u8; 32], u64>::empty(), btree_map_inv(&out.named),
    ))]
    fn default() -> Self { Self { any: 0, named: BTreeMap::new() } }
}

#[cfg(verus_keep_ghost)]
verus! {

broadcast use {
    axiom_key_obeys_cmp_spec_meaning,
    lemma_btree_map_get_ensures_if_obeys_cmp_concrete_eq,
    lemma_btree_map_insert_ensures_if_obeys_cmp_concrete_eq,
};

/// What a question answers of an entry.
pub(super) open spec fn told<K, V, F: Fn(&K, &V) -> Option<u64>>(bound: F, key: K, value: V) -> Option<u64> {
    choose|said: Option<u64>| call_ensures(bound, (&key, &value), said)
}

pub(super) open spec fn called<K, D: Fn(&K) -> [u8; 32]>(digest: D, key: K) -> [u8; 32] {
    choose|said: [u8; 32]| call_ensures(digest, (&key,), said)
}

/// Both questions have an answer to everything, and always the same.
pub(super) open spec fn steady<K, V, D: Fn(&K) -> [u8; 32], F: Fn(&K, &V) -> Option<u64>>(digest: D, bound: F) -> bool {
    &&& forall|key: K| #[trigger] call_requires(digest, (&key,))
    &&& forall|key: K, said: [u8; 32]| #[trigger] call_ensures(digest, (&key,), said) ==> said == called(digest, key)
    &&& forall|key: K, value: V| #[trigger] call_requires(bound, (&key, &value))
    &&& forall|key: K, value: V, said: Option<u64>| #[trigger] call_ensures(bound, (&key, &value), said) ==> said == told(bound, key, value)
}

/// The receipts below `bound` that name `digest` are closed.
pub(super) open spec fn closed_below(named: Map<[u8; 32], u64>, digest: [u8; 32], bound: u64) -> bool {
    at(named, digest) matches Some(held) && bound <= held
}

/// An erase of the table gave this bound.
pub(super) open spec fn given<K, V, F: Fn(&K, &V) -> Option<u64>>(erases: Map<K, V>, bound: F, value: u64) -> bool {
    exists|key: K| #[trigger] erases.contains_key(key) && told(bound, key, erases[key]) == Some(value)
}

/// An erase of the row with this digest gave this bound.
pub(super) open spec fn given_to<K, V, D: Fn(&K) -> [u8; 32], F: Fn(&K, &V) -> Option<u64>>(
    erases: Map<K, V>, digest: D, bound: F, row: [u8; 32], value: u64,
) -> bool {
    exists|key: K| #[trigger] erases.contains_key(key) && called(digest, key) == row && told(bound, key, erases[key]) == Some(value)
}

/// The entry names a version of its row that stands in the receiving history.
pub(super) open spec fn reaches_row(entry: LedgerBoundary, standing: Standing) -> bool {
    match entry.target {
        LedgerTarget::Whole { ordinal } => true,
        LedgerTarget::Exact(sources) => some_in(sources@, sources@.len() as int, standing.shared),
    }
}

pub(super) open spec fn some_in(sources: Seq<EraseMark>, upto: int, through: Option<u64>) -> bool {
    exists|k: int| 0 <= k < upto && decided_here(through, (#[trigger] sources[k]).version)
}

pub(super) open spec fn stands<S: Fn([u8; 16], Version) -> Standing>(standing: S, entry: LedgerBoundary) -> Standing {
    choose|said: Standing| call_ensures(standing, (entry.issuer, entry.version), said)
}

}

/// Whether one of the sources lies in the shared part.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == some_in(sources@, sources@.len() as int, through)))]
fn any_in(sources: &[EraseMark], through: Option<u64>) -> bool {
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant next <= sources@.len(), !some_in(sources@, next as int, through),
        decreases sources@.len() - next,
    ))]
    while next < sources.len() {
        if lies_in(sources[next].version, through) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(decided_here(through, sources@[next as int].version)); }
            return true;
        }
        next += 1;
    }
    false
}

/// The version below which the entries of one row close the receipts that read it: the latest at which one of them takes
/// effect. None where no entry names a version of this history.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|issuer: [u8; 16], version: Version| #[trigger] call_requires(*standing, (issuer, version)),
        forall|i: int, said: Standing| 0 <= i < row@.len()
            && #[trigger] call_ensures(*standing, (row@[i].issuer, row@[i].version), said) ==> said == stands(*standing, row@[i]),
    ensures
        forall|i: int| 0 <= i < row@.len() && reaches_row(#[trigger] row@[i], stands(*standing, row@[i]))
            ==> (out matches Some(latest) && stands(*standing, row@[i]).below <= latest),
        out matches Some(latest) ==> exists|i: int| 0 <= i < row@.len() && reaches_row(#[trigger] row@[i], stands(*standing, row@[i]))
            && stands(*standing, row@[i]).below == latest,
))]
pub(super) fn row_bound<S: Fn([u8; 16], Version) -> Standing>(row: &[LedgerBoundary], standing: &S) -> Option<u64> {
    let mut latest: Option<u64> = None;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= row@.len(),
            forall|issuer: [u8; 16], version: Version| #[trigger] call_requires(*standing, (issuer, version)),
            forall|i: int, said: Standing| 0 <= i < row@.len()
                && #[trigger] call_ensures(*standing, (row@[i].issuer, row@[i].version), said) ==> said == stands(*standing, row@[i]),
            forall|i: int| 0 <= i < next && reaches_row(#[trigger] row@[i], stands(*standing, row@[i]))
                ==> (latest matches Some(latest) && stands(*standing, row@[i]).below <= latest),
            latest matches Some(latest) ==> exists|i: int| 0 <= i < next && reaches_row(#[trigger] row@[i], stands(*standing, row@[i]))
                && stands(*standing, row@[i]).below == latest,
        decreases row@.len() - next,
    ))]
    while next < row.len() {
        let entry = &row[next];
        let stood = (*standing)(entry.issuer, entry.version);
        #[cfg(verus_keep_ghost)]
        proof! { assert(stood == stands(*standing, row@[next as int])); }
        let reaches = match &entry.target {
            LedgerTarget::Whole { .. } => true,
            LedgerTarget::Exact(sources) => any_in(&**sources, stood.shared),
        };
        let further_on = match latest { Some(held) => stood.below > held, None => true };
        if reaches && further_on { latest = Some(stood.below); }
        next += 1;
    }
    latest
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ClosedDependencies {
    /// Closes the receipts older than some erase of the lineage, whatever it named.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).named == old(self).named,
        final(self).any == (if old(self).any < below { below } else { old(self).any }),
    ))]
    pub(super) fn close_any(&mut self, below: u64) {
        if self.any < below { self.any = below; }
    }

    /// Closes the receipts that the erases of one table reach, under each row, under the table and under the lineage. `bound` says
    /// below which version an entry of `erases` closes them, and `digest` how a receipt names its row.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires steady(digest, bound), sound(&old(self).named), sound(erases),
        ensures
            sound(&final(self).named),
            old(self).any <= final(self).any,
            forall|row: [u8; 32], held: u64| closed_below(old(self).named@, row, held) ==> #[trigger] closed_below(final(self).named@, row, held),
            forall|key: K, below: u64| #![trigger erases@.contains_key(key), closed_below(final(self).named@, table, below)]
                erases@.contains_key(key) && told(bound, key, erases@[key]) == Some(below) ==> {
                    &&& closed_below(final(self).named@, called(digest, key), below)
                    &&& closed_below(final(self).named@, table, below)
                    &&& below <= final(self).any
                },
            forall|row: [u8; 32]| #![trigger at(final(self).named@, row)] at(final(self).named@, row) matches Some(kept) ==> {
                ||| at(old(self).named@, row) == Some(kept)
                ||| given_to(erases@, digest, bound, row, kept)
                ||| row == table && given(erases@, bound, kept)
            },
            final(self).any == old(self).any || given(erases@, bound, final(self).any),
    ))]
    pub(super) fn close<K: Ord, V, D: Fn(&K) -> [u8; 32], F: Fn(&K, &V) -> Option<u64>>(
        &mut self, table: [u8; 32], erases: &BTreeMap<K, V>, digest: D, bound: F,
    ) {
        let entries = erases.iter();
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost all = entries.remaining();
            let ghost was = self.named@;
            let ghost any = self.any;
        }
        #[cfg(verus_keep_ghost)]
        proof! { pairs_walk(all, erases@); }
        let mut latest: Option<u64> = None;
        #[cfg_attr(verus_keep_ghost, verus_spec(iter =>
            invariant
                iter.seq() == all, steady(digest, bound), sound(&self.named), walks(all, erases@), self.any == any,
                forall|row: [u8; 32], held: u64| closed_below(was, row, held) ==> #[trigger] closed_below(self.named@, row, held),
                forall|key: K| #[trigger] met(all, iter.index@ as int, key) ==> (told(bound, key, erases@[key]) matches Some(below) ==> {
                    &&& closed_below(self.named@, called(digest, key), below)
                    &&& latest matches Some(latest) && below <= latest
                }),
                forall|row: [u8; 32]| #![trigger at(self.named@, row)] at(self.named@, row) matches Some(kept)
                    ==> at(was, row) == Some(kept) || given_to(erases@, digest, bound, row, kept),
                latest matches Some(latest) ==> given(erases@, bound, latest),
        ))]
        for (key, value) in entries {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = self.named@; }
            #[cfg(verus_keep_ghost)]
            proof! {
                one_more_is_met(all, iter.index@ as int);
                assert(*all[iter.index@ as int].0 == *key);
                assert(erases@.contains_key(*key) && erases@[*key] == *value);
            }
            if let Some(below) = bound(key, value) {
                let row = digest(key);
                note(&mut self.named, row, below, further);
                let further_on = match latest { Some(held) => below > held, None => true };
                if further_on { latest = Some(below); }
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(given_to(erases@, digest, bound, row, below));
                    assert(given(erases@, bound, below));
                    let _ = (at(held, row), at(self.named@, row));
                    assert forall|other: [u8; 32], least: u64| closed_below(held, other, least)
                        implies #[trigger] closed_below(self.named@, other, least) by {
                        if other != row { assert(at(self.named@, other) == at(held, other)); }
                    }
                    assert forall|other: [u8; 32]| #![trigger at(self.named@, other)] at(self.named@, other) is Some
                        implies at(was, other) == at(self.named@, other)
                            || given_to(erases@, digest, bound, other, at(self.named@, other)->Some_0) by {
                        let _ = at(held, other);
                    }
                }
            }
        }
        if let Some(below) = latest {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost held = self.named@; }
            note(&mut self.named, table, below, further);
            self.close_any(below);
            #[cfg(verus_keep_ghost)]
            proof! {
                let _ = (at(held, table), at(self.named@, table));
                assert forall|other: [u8; 32], least: u64| closed_below(held, other, least)
                    implies #[trigger] closed_below(self.named@, other, least) by {
                    if other != table { assert(at(self.named@, other) == at(held, other)); }
                }
                assert forall|row: [u8; 32]| #![trigger at(self.named@, row)] at(self.named@, row) is Some implies {
                    ||| at(was, row) == at(self.named@, row)
                    ||| given_to(erases@, digest, bound, row, at(self.named@, row)->Some_0)
                    ||| row == table && given(erases@, bound, at(self.named@, row)->Some_0)
                } by { let _ = at(held, row); }
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|key: K, below: u64| #![trigger erases@.contains_key(key), closed_below(self.named@, table, below)]
                erases@.contains_key(key) && told(bound, key, erases@[key]) == Some(below) implies {
                    &&& closed_below(self.named@, called(digest, key), below)
                    &&& closed_below(self.named@, table, below)
                    &&& below <= self.any
                } by {
                assert(met(all, all.len() as int, key));
            }
        }
    }
}
