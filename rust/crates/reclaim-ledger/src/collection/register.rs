//! The publication observation of a single root-register read. A hold
//! prevents disposal, while only a covered entry can answer this query.

#![allow(unexpected_cfgs)]

use logkeeper_contract::digest_eq;
#[cfg(not(verus_keep_ghost))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A registered root is its physical position and catalog digest.
pub type RegisteredRoot = (u64, [u8; 32]);

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, Serialize, Deserialize))]
pub(crate) enum Coverage {
    ImportedBirth,
    Log { publication: u64, covered: u64 },
    /// A sealed predecessor or parked head, bound to its entire encoded root.
    Seal { object: [u8; 32] },
}

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq, Serialize, Deserialize))]
#[cfg_attr(not(verus_keep_ghost), serde(deny_unknown_fields))]
pub(crate) struct CoveredRoot {
    pub root: RegisteredRoot,
    pub evidence: Coverage,
}

/// A compact projection of the retained history. Staging and first-split
/// leases protect bytes but cannot supply a publication to a reader.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize))]
#[cfg_attr(not(verus_keep_ghost), serde(deny_unknown_fields))]
pub struct RootRegister {
    pub epoch: u64,
    pub(super) covered: Vec<CoveredRoot>,
    pub(super) pending: Vec<RegisteredRoot>,
    pub(super) first_split_scan: Option<RegisteredRoot>,
}

/// A publication and any additional whole-image constraint, borrowed
/// together from the same covered entry of an observed register.
#[derive(Clone, Copy)]
pub struct PublishedRoot<'a>(&'a CoveredRoot);

#[cfg(verus_keep_ghost)]
verus! {
impl<'a> PublishedRoot<'a> {
    pub closed spec fn key(self) -> RegisteredRoot { self.0.root }

    pub closed spec fn constraint(self) -> Option<[u8; 32]> {
        match self.0.evidence {
            Coverage::Seal { object } => Some(object),
            _ => None,
        }
    }
}

impl RootRegister {
    pub closed spec fn first(self, root: RegisteredRoot, i: int) -> bool {
        &&& 0 <= i < self.covered@.len()
        &&& self.covered@[i].root == root
        &&& forall|j: int| 0 <= j < i ==> self.covered@[j].root != root
    }

    pub closed spec fn lookup(self, root: RegisteredRoot) -> Option<Option<[u8; 32]>> {
        if exists|i: int| self.first(root, i) {
            let i = choose|i: int| self.first(root, i);
            Some(PublishedRoot(&self.covered@[i]).constraint())
        } else {
            None
        }
    }

    proof fn found(&self, root: RegisteredRoot, i: int)
        requires self.first(root, i),
        ensures self.lookup(root) == Some(PublishedRoot(&self.covered@[i]).constraint()),
    {
        assert(exists|j: int| self.first(root, j));
        let j = choose|j: int| self.first(root, j);
        assert(i == j);
    }

    pub(super) proof fn publication_at(&self, i: int)
        requires
            0 <= i < self.covered@.len(),
            forall|j: int| 0 <= j < i ==> self.covered@[j].root.0 != self.covered@[i].root.0,
        ensures self.lookup(self.covered@[i].root) == Some(match self.covered@[i].evidence {
            Coverage::Seal { object } => Some(object),
            _ => None,
        }),
    {
        self.found(self.covered@[i].root, i);
    }

    pub(super) proof fn same_publications(&self, other: &Self, root: RegisteredRoot)
        requires self.covered@ == other.covered@,
        ensures self.lookup(root) == other.lookup(root),
    {
        if exists|i: int| self.first(root, i) {
            let i = choose|i: int| self.first(root, i);
            self.found(root, i);
            other.found(root, i);
        } else {
            assert forall|i: int| !other.first(root, i) by {
                if other.first(root, i) { assert(self.first(root, i)); }
            }
        }
    }

    proof fn earliest(&self, root: RegisteredRoot, i: int)
        requires 0 <= i < self.covered@.len(), self.covered@[i].root == root,
        ensures self.lookup(root).is_some(),
        decreases i,
    {
        if self.first(root, i) {
            self.found(root, i);
        } else {
            let j = choose|j: int| 0 <= j < i && self.covered@[j].root == root;
            self.earliest(root, j);
        }
    }

    pub closed spec fn listed(self, root: RegisteredRoot) -> bool {
        exists|i: int| 0 <= i < self.covered@.len() && self.covered@[i].root == root
    }

    pub closed spec fn inspected(self, root: RegisteredRoot, n: nat) -> bool {
        &&& n <= self.covered@.len()
        &&& if self.listed(root) { self.first(root, n - 1) } else { n == self.covered@.len() }
    }

    pub proof fn exact_cost(&self, root: RegisteredRoot, n: nat, m: nat)
        requires self.inspected(root, n), self.inspected(root, m),
        ensures n == m,
    {}

    pub proof fn membership(&self, root: RegisteredRoot)
        ensures self.lookup(root).is_some() == self.listed(root),
    {
        if self.listed(root) {
            let i = choose|i: int| 0 <= i < self.covered@.len() && self.covered@[i].root == root;
            self.earliest(root, i);
        } else {
            assert forall|i: int| !self.first(root, i) by {}
        }
    }

    pub(super) proof fn occurrence(&self, root: RegisteredRoot)
        ensures self.lookup(root).is_some() ==
            (exists|i: int| 0 <= i < self.covered@.len() && self.covered@[i].root == root),
    {
        self.membership(root);
    }

    // No ordering, position uniqueness or freshness assumption is needed
    // to show that a hold alone confers no authority.
    pub proof fn publication_iff(&self, root: RegisteredRoot)
        ensures self.listed(root) == (exists|d: [u8; 32]| #[trigger] allows(self.lookup(root), d)),
    {
        self.membership(root);
        if let Some(held) = self.lookup(root) {
            let d = match held { Some(d) => d, None => arbitrary::<[u8; 32]>() };
            assert(allows(self.lookup(root), d));
        }
    }
}

pub open spec fn allows(p: Option<Option<[u8; 32]>>, object: [u8; 32]) -> bool {
    match p {
        None => false,
        Some(None) => true,
        Some(Some(held)) => object == held,
    }
}

// Absence, unrestricted publication and a particular sealed image
// give pairwise distinct answers to whole-image queries.
pub proof fn projection_residual(a: Option<Option<[u8; 32]>>, b: Option<Option<[u8; 32]>>)
    ensures
        (forall|d: [u8; 32]| #[trigger] allows(a, d) == allows(b, d)) == (a == b),
{
    if forall|d: [u8; 32]| #[trigger] allows(a, d) == allows(b, d) {
        let x: [u8; 32] = [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                           0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        let y: [u8; 32] = [1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                           0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0];
        assert(x[0] != y[0]);
        assert(allows(a, x) == allows(b, x));
        assert(allows(a, y) == allows(b, y));
        if let Some(Some(d)) = a {
            assert(allows(a, d));
            assert(allows(b, d));
        }
        if let Some(Some(d)) = b { assert(allows(a, d)); }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'a> PublishedRoot<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.key()))]
    pub fn root(self) -> RegisteredRoot { self.0.root }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.constraint()))]
    pub fn object(self) -> Option<[u8; 32]> {
        match self.0.evidence {
            Coverage::Seal { object } => Some(object),
            Coverage::ImportedBirth | Coverage::Log { .. } => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == allows(Some(self.constraint()), *object),
    ))]
    fn admits(self, object: &[u8; 32]) -> bool {
        let Some(held) = self.object() else { return true; };
        digest_eq(&held, object)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootRegister {
    /// Resolve one exact identity with a single pass through the winners.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.lookup(root).is_some(),
        out matches Some(entry) ==> entry.key() == root && self.lookup(root) == Some(entry.constraint()),
        self.inspected(root, final(inspected)@),
    ))]
    pub fn publication(
        &self, root: RegisteredRoot,
        #[cfg(verus_keep_ghost)] inspected: &mut Ghost<nat>,
    ) -> Option<PublishedRoot<'_>> {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.covered@.len(),
                forall|j: int| 0 <= j < i ==> self.covered@[j].root != root,
            decreases self.covered@.len() - i,
        ))]
        while i < self.covered.len() {
            let held = &self.covered[i];
            if held.root.0 == root.0 && digest_eq(&held.root.1, &root.1) {
                #[cfg(verus_keep_ghost)]
                proof! {
                    self.found(root, i as int);
                    assert(self.listed(root));
                    *inspected = Ghost(i as nat + 1);
                }
                return Some(PublishedRoot(held));
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|j: int| !self.first(root, j) by {}
            *inspected = Ghost(i as nat);
        }
        None
    }

    /// Check the current publication and any installed seal together.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == allows(self.lookup(root), *object),
        out matches Some(entry) ==> entry.key() == root && self.lookup(root) == Some(entry.constraint()),
        self.inspected(root, final(inspected)@),
    ))]
    pub fn published_image(
        &self, root: RegisteredRoot, object: &[u8; 32],
        #[cfg(verus_keep_ghost)] inspected: &mut Ghost<nat>,
    ) -> Option<PublishedRoot<'_>> {
        let entry = self.publication(root, #[cfg(verus_keep_ghost)] inspected)?;
        if entry.admits(object) { Some(entry) } else { None }
    }
}

#[cfg(not(verus_keep_ghost))]
impl RootRegister {
    pub fn published_objects(&self) -> impl Iterator<Item = PublishedRoot<'_>> {
        self.covered.iter().map(PublishedRoot)
    }

    pub fn root_published(&self) -> impl Iterator<Item = RegisteredRoot> + '_ {
        self.published_objects().map(PublishedRoot::root)
    }
}
