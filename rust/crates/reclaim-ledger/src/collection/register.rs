//! The publication observation of a single root-register read. A hold
//! prevents disposal, while only a covered entry can answer this query.

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
use crate::root_history::coverage::names_root;
#[cfg(verus_keep_ghost)]
use crate::root_history::coverage::NO_ROOT;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A registered root is its physical position and catalog digest.
pub type RegisteredRoot = (u64, [u8; 32]);

/// Publication, retirement joins and listed records must agree on the entire root identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (held == requested)))]
pub(super) fn same_root(held: RegisteredRoot, requested: RegisteredRoot) -> bool {
    held.0 == requested.0 && held.1 == requested.1
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(crate) enum Coverage {
    ImportedBirth,
    Log { publication: u64, covered: u64 },
    /// A sealed predecessor or parked head, bound to its entire encoded root.
    Seal { object: [u8; 32] },
}

/// The same physical key carries different evidence in a replay fold
/// and in a register. Only the former needs control positions.
#[derive(Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Serialize, Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub(crate) struct CoveredRoot<E: Copy = Coverage> {
    pub root: RegisteredRoot,
    pub evidence: E,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E: Copy> Clone for CoveredRoot<E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == *self))]
    fn clone(&self) -> Self { *self }
}

/// A missing seal must never decode as unrestricted publication.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ImageConstraint {
    Catalog,
    Seal { object: [u8; 32] },
}

pub(super) type RegisteredEntry = CoveredRoot<ImageConstraint>;

#[cfg(verus_keep_ghost)]
verus! {
impl CoveredRoot {
    pub(super) open spec fn observation(self) -> RegisteredEntry {
        RegisteredEntry {
            root: self.root,
            evidence: match self.evidence {
                Coverage::Seal { object } => ImageConstraint::Seal { object },
                _ => ImageConstraint::Catalog,
            },
        }
    }
}

impl RegisteredEntry {
    pub(super) open spec fn admissible(self) -> bool {
        match self.evidence {
            ImageConstraint::Catalog => self.root.0 < u64::MAX - 1,
            ImageConstraint::Seal { object } => self.root.0 < u64::MAX && object != NO_ROOT,
        }
    }

    pub(super) open spec fn installed(self) -> Option<CoveredRoot> {
        match self.evidence {
            ImageConstraint::Seal { object } => Some(CoveredRoot { root: self.root, evidence: Coverage::Seal { object } }),
            ImageConstraint::Catalog => None,
        }
    }

    // The catalog cut needs room for two subsequent log controls. At
    // zero an imported birth is also possible. Only a seal can occupy
    // the penultimate cut. This characterizes the image of the projection.
    pub(super) proof fn realizable(self)
        ensures self.admissible() ==
            (exists|record: CoveredRoot| record.well_formed() && #[trigger] record.observation() == self),
    {
        if self.admissible() {
            let at = self.root.0;
            let evidence = match self.evidence {
                ImageConstraint::Catalog => Coverage::Log {
                    publication: (at + 1) as u64, covered: (at + 2) as u64,
                },
                ImageConstraint::Seal { object } => Coverage::Seal { object },
            };
            let record = CoveredRoot { root: self.root, evidence };
            assert(record.well_formed() && record.observation() == self);
        } else {
            assert forall|record: CoveredRoot| record.well_formed() implies
                #[trigger] record.observation() != self by {
                assert(record.observation().admissible());
            }
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CoveredRoot {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.observation(),
        self.well_formed() ==> out.admissible(),
    ))]
    pub(super) fn recorded(self) -> RegisteredEntry {
        let evidence = match self.evidence {
            Coverage::Seal { object } => ImageConstraint::Seal { object },
            Coverage::ImportedBirth | Coverage::Log { .. } => ImageConstraint::Catalog,
        };
        RegisteredEntry { root: self.root, evidence }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RegisteredEntry {
    /// Whether this is the catalog of an imported birth. A writer appends its genesis before it cuts a root, so no root of a
    /// log lies at position zero, and a sealed one there names its own object.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.evidence is Catalog && self.root.0 == 0)))]
    fn is_birth(&self) -> bool {
        match self.evidence {
            ImageConstraint::Catalog => self.root.0 == 0,
            ImageConstraint::Seal { .. } => false,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.admissible()))]
    pub(super) fn valid_entry(self) -> bool {
        match self.evidence {
            ImageConstraint::Catalog => self.root.0 < u64::MAX - 1,
            ImageConstraint::Seal { object } => self.root.0 < u64::MAX && names_root(&object),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.installed(),
        out matches Some(record) ==> record.observation() == self && (self.admissible() ==> record.well_formed()),
    ))]
    pub(super) fn seal(self) -> Option<CoveredRoot> {
        match self.evidence {
            ImageConstraint::Catalog => None,
            ImageConstraint::Seal { object } => Some(CoveredRoot { root: self.root, evidence: Coverage::Seal { object } }),
        }
    }
}

/// A compact projection of the retained history. Staging
/// holds protect bytes but cannot supply a publication to a reader.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RootRegister {
    pub epoch: u64,
    pub(super) covered: Vec<RegisteredEntry>,
    pub(super) pending: Vec<RegisteredRoot>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RootRegister {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.epoch == 0, out.is_empty()))]
    fn default() -> Self { Self { epoch: 0, covered: Vec::new(), pending: Vec::new() } }
}

/// A publication and any additional whole-image constraint, borrowed
/// together from the same covered entry of an observed register.
#[derive(Clone, Copy)]
pub struct PublishedRoot<'a>(&'a RegisteredEntry);

#[cfg(verus_keep_ghost)]
verus! {
impl<'a> PublishedRoot<'a> {
    pub closed spec fn key(self) -> RegisteredRoot { self.0.root }

    pub closed spec fn constraint(self) -> Option<[u8; 32]> {
        match self.0.evidence {
            ImageConstraint::Seal { object } => Some(object),
            _ => None,
        }
    }
}

impl RootRegister {
    pub closed spec fn is_empty(self) -> bool {
        self.covered@.len() == 0 && self.pending@.len() == 0
    }

    pub(super) proof fn empty_register(&self)
        requires self.is_empty(),
        ensures self.covered@.len() == 0, self.pending@.len() == 0,
    {}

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
            ImageConstraint::Seal { object } => Some(object),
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

    pub closed spec fn sealed_at(self, at: u64, object: [u8; 32], i: int) -> bool {
        &&& 0 <= i < self.covered@.len()
        &&& self.covered@[i].root.0 == at
        &&& PublishedRoot(&self.covered@[i]).constraint() == Some(object)
    }

    pub closed spec fn seals(self, at: u64, object: [u8; 32]) -> bool {
        exists|i: int| self.sealed_at(at, object, i)
    }

    pub(super) proof fn seal_covers(&self, at: u64, object: [u8; 32])
        requires self.seals(at, object),
        ensures exists|i: int| 0 <= i < self.covered@.len() && (#[trigger] self.covered@[i]).root.0 == at,
    {
        let i = choose|i: int| self.sealed_at(at, object, i);
        assert(self.covered@[i].root.0 == at);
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


// Test the stored catalog and object, with no reference to the log
// positions or to how the observation was obtained.
pub(super) open spec fn reading(
    record: Option<RegisteredEntry>, root: RegisteredRoot,
) -> Option<Option<[u8; 32]>> {
    match record {
        Some(held) => if root == held.root { Some(match held.evidence {
            ImageConstraint::Catalog => None,
            ImageConstraint::Seal { object } => Some(object),
        }) } else { None },
        None => None,
    }
}

pub(super) open spec fn accepts(
    record: Option<CoveredRoot>, root: RegisteredRoot, image: [u8; 32],
) -> bool {
    match record {
        Some(held) => held.root == root && match held.evidence {
            Coverage::Seal { object } => object == image,
            Coverage::Log { .. } | Coverage::ImportedBirth => true,
        },
        None => false,
    }
}

pub(super) open spec fn observed(record: Option<CoveredRoot>) -> Option<RegisteredEntry> {
    match record { Some(r) => Some(r.observation()), None => None }
}

// Every distinction retained at one position has an image witness.
// Conversely, every journal record in the same class answers identically.
pub(super) proof fn observation_iff(left: Option<CoveredRoot>, right: Option<CoveredRoot>)
    ensures
        (forall|root: RegisteredRoot, image: [u8; 32]| #[trigger] accepts(left, root, image) ==
            #[trigger] accepts(right, root, image)) == (observed(left) == observed(right)),
{
    if forall|root: RegisteredRoot, image: [u8; 32]| #[trigger] accepts(left, root, image) ==
        #[trigger] accepts(right, root, image) {
        let a = observed(left);
        let b = observed(right);
        assert forall|r: RegisteredRoot| #[trigger] reading(a, r) == #[trigger] reading(b, r) by {
            assert forall|d: [u8; 32]| #[trigger] allows(reading(a, r), d) == allows(reading(b, r), d) by {
                assert(accepts(left, r, d) == accepts(right, r, d));
            }
            projection_residual(reading(a, r), reading(b, r));
        }
        if let Some(record) = a { assert(reading(a, record.root) == reading(b, record.root)); }
        if let Some(record) = b { assert(reading(a, record.root) == reading(b, record.root)); }
    } else if observed(left) == observed(right) {
        assert forall|root: RegisteredRoot, image: [u8; 32]| #[trigger] accepts(left, root, image) ==
            #[trigger] accepts(right, root, image) by {}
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
    /// A sealed image can stand at zero. Only the imported catalog there lacks an object of this database.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_none() == (entry.evidence is Catalog && entry.root.0 == 0),
        out matches Some(own) ==> own.0 == entry && own.key() == entry.root
            && Some(own.constraint()) == reading(Some(*entry), entry.root),
    ))]
    pub(super) fn own_object(entry: &'a RegisteredEntry) -> Option<Self> {
        if entry.is_birth() { None } else { Some(Self(entry)) }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.key()))]
    pub fn root(self) -> RegisteredRoot { self.0.root }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.constraint()))]
    pub fn object(self) -> Option<[u8; 32]> {
        match self.0.evidence {
            ImageConstraint::Seal { object } => Some(object),
            ImageConstraint::Catalog => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == allows(Some(self.constraint()), *object),
    ))]
    fn admits(self, object: &[u8; 32]) -> bool {
        let Some(held) = self.object() else { return true; };
        &held == object
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootRegister {
    /// Resolve one exact identity with a single pass through the winners.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.lookup(root).is_some(),
        out matches Some(entry) ==> entry.key() == root && self.lookup(root) == Some(entry.constraint()),
    ))]
    pub fn publication(&self, root: RegisteredRoot) -> Option<PublishedRoot<'_>> {
        #[cfg(verus_keep_ghost)]
        let mut inspected = verus_exec_expr! { Ghost(0nat) };
        self.scan_publication(root, #[cfg(verus_keep_ghost)] &mut inspected)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == self.lookup(root).is_some(),
        out matches Some(entry) ==> entry.key() == root && self.lookup(root) == Some(entry.constraint()),
        self.inspected(root, final(inspected)@),
    ))]
    fn scan_publication(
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
            if same_root(held.root, root) {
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
    ))]
    pub fn published_image(&self, root: RegisteredRoot, object: &[u8; 32]) -> Option<PublishedRoot<'_>> {
        #[cfg(verus_keep_ghost)]
        let mut inspected = verus_exec_expr! { Ghost(0nat) };
        self.scan_image(root, object, #[cfg(verus_keep_ghost)] &mut inspected)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == allows(self.lookup(root), *object),
        out matches Some(entry) ==> entry.key() == root && self.lookup(root) == Some(entry.constraint()),
        self.inspected(root, final(inspected)@),
    ))]
    fn scan_image(
        &self, root: RegisteredRoot, object: &[u8; 32],
        #[cfg(verus_keep_ghost)] inspected: &mut Ghost<nat>,
    ) -> Option<PublishedRoot<'_>> {
        let entry = self.scan_publication(root, #[cfg(verus_keep_ghost)] inspected)?;
        if entry.admits(object) { Some(entry) } else { None }
    }

    /// Whether a covered entry holds the whole-image seal of `checkpoint`'s own object at its cut. A pending root,
    /// another object at that cut and a catalog-only entry do not.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.seals(checkpoint.cursor().through().0, checkpoint.digest())))]
    pub fn selects_seal(&self, checkpoint: &rtdb_log::DurableRoot) -> bool {
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.covered@.len(),
                forall|j: int| 0 <= j < i ==> !self.sealed_at(checkpoint.cursor().through().0, checkpoint.digest(), j),
            decreases self.covered@.len() - i,
        ))]
        while i < self.covered.len() {
            let entry = PublishedRoot(&self.covered[i]);
            let own = match entry.object() { Some(held) => held == checkpoint.digest(), None => false };
            if own && entry.root().0 == checkpoint.cursor().through().0 {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.sealed_at(checkpoint.cursor().through().0, checkpoint.digest(), i as int)); }
                return true;
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert forall|j: int| !self.sealed_at(checkpoint.cursor().through().0, checkpoint.digest(), j) by {} }
        false
    }
}
