//! Evidence that an object was put under a claim, and that the claim outlives the append which publishes it.
//!
//! A collector removes an unpublished object only once a keeper's floor reaches the claim's deadline
//! (`rtdb_domain::lapse::lapsed`), or once the writer epoch that claimed it ended. The publication therefore waits for
//! the put, and then asks a fresh keeper ceiling whether the claim still has the commit margin left. An answer above
//! that ceiling says the object is there now, and stays there for the margin. The answer names the claim, so the append
//! learns whose claim it is and when it ends.
//!
//! What was put is told by name. [`all_stored`] decides whether a record names only stored objects, and [`names_agree`]
//! whether a rebuilt catalog names exactly those stored for it.
//!
//! `verification/verus/root_cover` mounts this file. Its law `window` says that no collector ends the claim
//! within the commit margin.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The terms an object was put under. They describe a claim and prove nothing alone.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Claim {
    pub database: DatabaseId,
    /// The writer epoch that made the claim, or that gave it to the worker that did.
    pub epoch: WriterEpoch,
    /// When the claim ends, in Unix microseconds. 0 is a claim with no deadline, which ends with its writer epoch.
    pub expires: u64,
}

/// The object that `T` names was put under `claim`, and the put was confirmed. That stays true. Whether the object is
/// still protected is asked of the claim ([`Stored::outlasting`]).
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stored<T> {
    named: T,
    claim: Claim,
}

/// A [`Stored`] object whose claim outlived the commit margin when it was last asked. An append consumes it.
///
/// It is perishable: it says nothing once keeper time reaches the claim's deadline, or once the writer epoch of the claim
/// ends. So it is asked last before the append, and it keeps the claim. [`Self::append_by`] gives the object only to that
/// writer of that database, together with the deadline, and the keepers refuse the append from the deadline on. A
/// writer that was stopped and has heard no keeper since is caught by that too.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PublishableNow<T> {
    named: T,
    claim: Claim,
}

/// An object's name as words: its producer's space in four, then its sequence.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Name {
    pub a: u64,
    pub b: u64,
    pub c: u64,
    pub d: u64,
    pub seq: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A claim holds through `needed`: it has no deadline, or its deadline is a keeper time later than that.
pub open spec fn outlasts(expires: nat, needed: int) -> bool {
    expires == 0 || (needed < expires && expires <= i64::MAX)
}

impl<T> Stored<T> {
    pub closed spec fn object(self) -> T { self.named }

    pub closed spec fn terms(self) -> Claim { self.claim }

    pub open spec fn deadline(self) -> u64 { self.terms().expires }
}

impl<T> PublishableNow<T> {
    pub closed spec fn object(self) -> T { self.named }

    pub closed spec fn terms(self) -> Claim { self.claim }
}

}

/// Whether a claim that ends at `expires` still protects its object at `needed`, the margin past a keeper's ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == outlasts(expires as nat, needed as int)))]
pub fn claim_outlasts(expires: u64, needed: i64) -> bool {
    expires == 0 || (expires <= i64::MAX as u64 && needed < expires as i64)
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Name {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self == other)))]
    fn same(self, other: Self) -> bool {
        self.a == other.a && self.b == other.b && self.c == other.c && self.d == other.d && self.seq == other.seq
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stored@.contains(name)))]
fn is_stored(name: Name, stored: &[Name]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= stored@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] stored@[k] != name,
        decreases stored@.len() - i,
    ))]
    while i < stored.len() {
        if stored[i].same(name) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(stored@[i as int] == name); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether every name of a record is one of a stored object.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|i: int| 0 <= i < named@.len() ==> stored@.contains(#[trigger] named@[i])),
))]
pub fn all_stored(named: &[Name], stored: &[Name]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= named@.len(),
            forall|k: int| 0 <= k < i ==> stored@.contains(#[trigger] named@[k]),
        decreases named@.len() - i,
    ))]
    while i < named.len() {
        if !is_stored(named[i], stored) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!stored@.contains(named@[i as int])); }
            return false;
        }
        i += 1;
    }
    true
}

/// Whether a catalog names exactly the stored objects.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|name: Name| #[trigger] named@.contains(name) == stored@.contains(name)),
))]
pub fn names_agree(named: &[Name], stored: &[Name]) -> bool {
    let known = all_stored(named, stored);
    let used = all_stored(stored, named);
    #[cfg(verus_keep_ghost)]
    proof! {
        if known && used {
            assert forall|name: Name| #[trigger] named@.contains(name) == stored@.contains(name) by {
                if named@.contains(name) {
                    let i = choose|i: int| 0 <= i < named@.len() && named@[i] == name;
                    assert(stored@.contains(named@[i]));
                }
                if stored@.contains(name) {
                    let i = choose|i: int| 0 <= i < stored@.len() && stored@[i] == name;
                    assert(named@.contains(stored@[i]));
                }
            }
        }
        if !known {
            let i = choose|i: int| 0 <= i < named@.len() && !stored@.contains(#[trigger] named@[i]);
            assert(named@.contains(named@[i]));
        }
        if !used {
            let i = choose|i: int| 0 <= i < stored@.len() && !named@.contains(#[trigger] stored@[i]);
            assert(stored@.contains(stored@[i]));
            assert(!named@.contains(stored@[i]));
        }
    }
    known && used
}

/// Formed where the put was awaited.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.object() == named, out.terms() == claim))]
pub(super) fn stored<T>(named: T, claim: Claim) -> Stored<T> { Stored { named, claim } }

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Stored<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.object()))]
    pub fn named(&self) -> &T { &self.named }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.deadline()))]
    pub fn expires(&self) -> u64 { self.claim.expires }

    /// The object may be published while its claim lasts past `needed`. A refusal gives the object back to collection.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(ready) => outlasts(self.deadline() as nat, needed as int)
                && ready.object() == self.object() && ready.terms() == self.terms(),
            None => !outlasts(self.deadline() as nat, needed as int),
        },
    ))]
    pub fn outlasting(self, needed: i64) -> Option<PublishableNow<T>> {
        if claim_outlasts(self.claim.expires, needed) {
            Some(PublishableNow { named: self.named, claim: self.claim })
        } else {
            None
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> PublishableNow<T> {
    /// Opens the object for one append by the writer of `database` at `epoch`, with the time by which the record must be
    /// ordered. Only the writer whose claim protects the object gets it: another epoch's claim can end at any time, and
    /// another database's record names other objects.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some == (self.terms().database == database && self.terms().epoch == epoch && self.terms().expires <= i64::MAX),
        out matches Some((named, until)) ==> named == self.object() && match until {
            Some(at) => at as int == self.terms().expires as int && 0 < at,
            None => self.terms().expires == 0,
        },
    ))]
    pub fn append_by(self, database: DatabaseId, epoch: WriterEpoch) -> Option<(T, Option<i64>)> {
        let Claim { database: owner, epoch: claimed, expires } = self.claim;
        if !owner.same(database) || claimed.0 != epoch.0 || expires > i64::MAX as u64 { return None; }
        let until = if expires == 0 { None } else { Some(expires as i64) };
        Some((self.named, until))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_is_stored_only_as_itself() {
        let name = |seq| Name { a: 1, b: 2, c: 3, d: 4, seq };
        let other = Name { d: 5, ..name(1) };
        assert!(all_stored(&[], &[]));
        assert!(all_stored(&[name(2), name(1)], &[name(1), name(2), name(3)]));
        assert!(!all_stored(&[name(1), name(4)], &[name(1), name(2)]));
        assert!(!all_stored(&[other], &[name(1)]), "another producer's object of the same sequence");
        assert!(names_agree(&[name(2), name(1), name(1)], &[name(1), name(2)]));
        assert!(!names_agree(&[name(1)], &[name(1), name(2)]), "an object put and then named by no file");
    }

    #[test]
    fn a_publication_needs_a_claim_that_ends_after_the_margin() {
        let until = |expires| stored(7, Claim { database: DatabaseId([1; 16]), epoch: WriterEpoch(3), expires });
        assert!(until(0).outlasting(i64::MAX).is_some() && until(100).outlasting(99).is_some());
        assert!(until(100).outlasting(100).is_none());
        assert!(until(u64::MAX).outlasting(0).is_none(), "no keeper time reaches this deadline");
        assert!(claim_outlasts(1, -1));
    }

    #[test]
    fn only_the_writer_that_claimed_an_object_appends_its_name() {
        let (own, epoch) = (DatabaseId([1; 16]), WriterEpoch(3));
        let ready = |expires| stored(7, Claim { database: own, epoch, expires }).outlasting(9).unwrap();
        assert_eq!(ready(100).append_by(own, epoch), Some((7, Some(100))), "the append learns when the claim ends");
        assert_eq!(ready(0).append_by(own, epoch), Some((7, None)));
        assert_eq!(ready(100).append_by(DatabaseId([2; 16]), epoch), None);
        assert_eq!(ready(0).append_by(own, WriterEpoch(4)), None, "the claim ended with the epoch that made it");
    }
}
