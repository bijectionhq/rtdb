//! What a caller expects of the epochs, and which of them differ from what was observed.
//!
//! `verification/verus/domain_epoch` mounts this file.

#![allow(unexpected_cfgs)]

use super::compare_step::{Compared, compare};
use crate::{cut_selection::{CutSelection, select_epoch}, domain::{DomainBucket, DomainName}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One entry of an expectation: the epoch of a whole domain (no bucket) or of one bucket of a partitioned domain.
/// Without an epoch the entry observes the domain and checks nothing: a domain not declared there observes no epoch.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DomainExpectation {
    pub domain: DomainName,
    pub bucket: Option<DomainBucket>,
    pub epoch: Option<u64>,
}

/// A caller's expectation of the structural epochs a read or a fresh write decision is judged under: each epoch it
/// names must equal the epoch in force, and each domain it names an epoch of must be declared there.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EpochExpectation {
    pub catalog: Option<u64>,
    pub erasure: Option<u64>,
    pub(super) domains: Vec<DomainExpectation>,
}

/// The epochs a checked expectation observed: the intrinsic epochs, and one per domain entry in its order.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ObservedEpochs {
    pub catalog: u64,
    /// `None` on a database with ancestors, whose erasure epoch an ancestor's mask can change without a local commit.
    pub erasure: Option<u64>,
    /// `None` for an observe-only entry naming a domain no table declares at the cut.
    pub domains: Vec<Option<u64>>,
}

/// The epochs of an expectation that differed: the intrinsic flags and the indexes of its differing domain entries.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct EpochChange {
    pub catalog: bool,
    pub erasure: bool,
    pub domains: Vec<u32>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The caller names an epoch and another one was observed.
pub open spec fn moved(expected: Option<u64>, observed: Option<u64>) -> bool {
    expected is Some && observed is Some && expected != observed
}

/// The caller names an epoch and none was observed.
pub open spec fn unseen(expected: Option<u64>, observed: Option<u64>) -> bool { expected is Some && observed is None }

pub open spec fn entry_moved(entries: Seq<DomainExpectation>, observed: Seq<Option<u64>>, i: int) -> bool {
    moved(entries[i].epoch, observed[i])
}

pub open spec fn aligned(expected: EpochExpectation, observed: ObservedEpochs) -> bool {
    &&& expected.entries().len() == observed.domains@.len()
    &&& !unseen(expected.erasure_named(), observed.erasure)
    &&& forall|i: int| 0 <= i < expected.entries().len() ==> !unseen((#[trigger] expected.entries()[i]).epoch, observed.domains@[i])
}

/// The first `upto` entries that moved are the ones listed, each once and in their order.
pub open spec fn lists(entries: Seq<DomainExpectation>, observed: Seq<Option<u64>>, listed: Seq<u32>, upto: int) -> bool {
    &&& forall|i: int| 0 <= i < upto && #[trigger] entry_moved(entries, observed, i) ==> listed.contains(i as u32)
    &&& forall|k: int| 0 <= k < listed.len() ==> (#[trigger] listed[k]) < upto && entry_moved(entries, observed, listed[k] as int)
    &&& forall|j: int, k: int| 0 <= j < k < listed.len() ==> #[trigger] listed[j] < #[trigger] listed[k]
}

impl EpochExpectation {
    pub closed spec fn entries(self) -> Seq<DomainExpectation> { self.domains@ }

    /// The catalog epoch that the caller names. A public contract can't read a field of a type that has a private one.
    pub closed spec fn catalog_named(self) -> Option<u64> { self.catalog }

    pub closed spec fn erasure_named(self) -> Option<u64> { self.erasure }
}

}

/// Whether the epoch in force is the expected one, where one is expected. `None` when the epoch in force is at its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> expected is None || (expected == Some(observed) && observed < u64::MAX),
    out is None <==> expected is Some && observed == u64::MAX,
))]
pub(super) fn in_force(expected: Option<u64>, observed: u64) -> Option<bool> {
    match compare(expected, observed) {
        Compared::Holds => Some(true),
        Compared::Moved => Some(false),
        Compared::Exhausted => None,
    }
}

/// Whether the observed epoch is another one than the expected, `None` where one is expected and none was observed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> unseen(expected, observed),
    out matches Some(differs) ==> differs == moved(expected, observed),
))]
fn differs(expected: Option<u64>, observed: Option<u64>) -> Option<bool> {
    let Some(want) = expected else { return Some(false); };
    let Some(have) = observed else { return None; };
    Some(!matches!(select_epoch(want, have), CutSelection::Admitted))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EpochExpectation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.entries()))]
    pub fn domains(&self) -> &[DomainExpectation] { self.domains.as_slice() }

    /// Reconstructs the exact changed entries from an aligned observation.
    /// Missing checked coordinates are unsupported, never evidence of a change.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.entries().len() <= u32::MAX ==> out.is_some() == aligned(*self, *observed),
        self.entries().len() <= u32::MAX ==> (out matches Some(change) ==>
            change.catalog == moved(self.catalog_named(), Some(observed.catalog))
            && change.erasure == moved(self.erasure_named(), observed.erasure)
            && lists(self.entries(), observed.domains@, change.domains@, self.entries().len() as int)),
    ))]
    pub fn changes(&self, observed: &ObservedEpochs) -> Option<EpochChange> {
        if self.domains.len() != observed.domains.len() || self.domains.len() > u32::MAX as usize { return None; }
        let catalog = differs(self.catalog, Some(observed.catalog))?;
        let erasure = differs(self.erasure, observed.erasure)?;
        let mut domains: Vec<u32> = Vec::new();
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.domains@.len(), self.domains@.len() == observed.domains@.len(), self.domains@.len() <= u32::MAX,
                self.entries() == self.domains@,
                forall|i: int| 0 <= i < at ==> !unseen((#[trigger] self.entries()[i]).epoch, observed.domains@[i]),
                lists(self.entries(), observed.domains@, domains@, at as int),
            decreases self.domains@.len() - at,
        ))]
        while at < self.domains.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = domains@; }
            if differs(self.domains[at].epoch, observed.domains[at])? {
                domains.push(at as u32);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(domains@[before.len() as int] == at as u32);
                    assert forall|i: int| 0 <= i < at + 1 && #[trigger] entry_moved(self.entries(), observed.domains@, i)
                        implies domains@.contains(i as u32) by {
                        if i < at {
                            let k = choose|k: int| 0 <= k < before.len() && before[k] == i as u32;
                            assert(domains@[k] == i as u32);
                        }
                    }
                }
            }
            at += 1;
        }
        Some(EpochChange { catalog, erasure, domains })
    }

    /// Whether it checks an epoch. One that checks none only observes, and no epoch can refuse it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.catalog_named() is Some || self.erasure_named() is Some
            || exists|i: int| 0 <= i < self.entries().len() && (#[trigger] self.entries()[i]).epoch is Some),
    ))]
    pub fn checks(&self) -> bool {
        if self.catalog.is_some() || self.erasure.is_some() { return true; }
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.domains@.len(), self.entries() == self.domains@,
                forall|i: int| 0 <= i < at ==> (#[trigger] self.entries()[i]).epoch is None,
            decreases self.domains@.len() - at,
        ))]
        while at < self.domains.len() {
            if self.domains[at].epoch.is_some() {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.entries()[at as int].epoch is Some); }
                return true;
            }
            at += 1;
        }
        false
    }

    /// `Some` unless it expects an erasure epoch of a database whose erasure epoch is not complete.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is None <==> self.erasure is Some && !complete_erasure))]
    pub(super) fn answerable(&self, complete_erasure: bool) -> Option<()> {
        if self.erasure.is_none() || complete_erasure { Some(()) } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EpochChange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!self.catalog && !self.erasure && self.domains@.len() == 0)))]
    pub fn is_empty(&self) -> bool { !self.catalog && !self.erasure && self.domains.is_empty() }
}
