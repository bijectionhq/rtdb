//! Evidence that an object was put under a claim, and that the claim outlives the append which publishes it.
//!
//! A collector removes an unpublished object only once a keeper's floor reaches the claim's deadline
//! (`rtdb_value::lapse::lapsed`), or once the writer epoch that claimed it ended. The publication therefore waits for
//! the put, and then asks a fresh keeper ceiling whether the claim still has the commit margin left. An answer above
//! that ceiling says the object is there now, and stays there for the margin.
//!
//! What was put is told by name. [`all_stored`] decides whether a record names only stored objects, and [`names_agree`]
//! whether a rebuilt catalog names exactly those stored for it.
//!
//! `verification/verus/root_cover` mounts this file. Its law `window` is the use of Bijection's `CheckpointLife`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The object that `T` names was claimed until `expires` (Unix microseconds, 0 for the writer epoch's own claim, which
/// has no deadline), and its put was confirmed.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub struct Stored<T> {
    named: T,
    expires: u64,
}

/// A [`Stored`] object whose claim outlived the commit margin when it was last asked. An append consumes it.
///
/// It says nothing after the claim lapses: it holds until keeper time reaches the instant it was asked for. So it is
/// asked last before the append, which must finish within the margin, and it is never kept across another wait. A
/// writer stopped for longer than the margin between the two is not caught here.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub struct Publishable<T> {
    named: T,
}

/// An object's name as words: its producer's space in four, then its sequence.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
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

    pub closed spec fn deadline(self) -> u64 { self.expires }
}

impl<T> Publishable<T> {
    pub closed spec fn object(self) -> T { self.named }
}

}

/// Whether a claim that ends at `expires` still protects its object at `needed`, the margin past a keeper's ceiling.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == outlasts(expires as nat, needed as int)))]
pub fn claim_outlasts(expires: u64, needed: i64) -> bool {
    expires == 0 || (expires <= i64::MAX as u64 && needed < expires as i64)
}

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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.object() == named, out.deadline() == expires))]
pub(super) fn stored<T>(named: T, expires: u64) -> Stored<T> { Stored { named, expires } }

impl<T> Stored<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.object()))]
    pub fn named(&self) -> &T { &self.named }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.deadline()))]
    pub fn expires(&self) -> u64 { self.expires }

    /// The object may be published while its claim lasts past `needed`. A refusal gives the object back to collection.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        match out {
            Some(ready) => outlasts(self.deadline() as nat, needed as int) && ready.object() == self.object(),
            None => !outlasts(self.deadline() as nat, needed as int),
        },
    ))]
    pub fn outlasting(self, needed: i64) -> Option<Publishable<T>> {
        if claim_outlasts(self.expires, needed) { Some(Publishable { named: self.named }) } else { None }
    }
}

impl<T> Publishable<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.object()))]
    pub fn into_named(self) -> T { self.named }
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
        assert_eq!(stored(7, 0).outlasting(i64::MAX).unwrap().into_named(), 7);
        assert_eq!(stored(7, 100).outlasting(99).unwrap().into_named(), 7);
        assert!(stored(7, 100).outlasting(100).is_none());
        assert!(stored(7, u64::MAX).outlasting(0).is_none(), "no keeper time reaches this deadline");
        assert!(claim_outlasts(1, -1));
    }
}
