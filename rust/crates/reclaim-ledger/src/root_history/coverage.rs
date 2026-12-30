//! Ordered coverage of physical root positions. A late log control may
//! certify an older image. Snapshot visibility also depends on that control.

#![allow(unexpected_cfgs)]

use rtdb_log::DurableRoot;
use rtdb_storage_encoding::coord::DatabaseId;
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use serde::{Deserialize, Serialize};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A registered root is its physical position and catalog digest.
pub type RegisteredRoot = (u64, [u8; 32]);

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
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
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Serialize, Deserialize))]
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

/// The digest that stands for no image. The log installs no root under it.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const NO_ROOT: [u8; 32] = [
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
];

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*digest != NO_ROOT)))]
pub(crate) fn names_root(digest: &[u8; 32]) -> bool { *digest != NO_ROOT }

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RootHistory {
    pub(crate) publications: Vec<super::publication::Publication>,
    // Strictly ordered by physical cut, independent of publication order.
    pub(crate) covered: Vec<CoveredRoot>,
}

/// Certified inside the root object. Its own publication is strictly later.
/// Only the newest basis and still-required segment bases cross a clean.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct RootCheckpoint {
    pub(super) covered: Vec<CoveredRoot>,
    pub(super) publication: Option<super::publication::Publication>,
}

#[cfg(verus_keep_ghost)]
verus! {
broadcast use super::search::digest_eq_spec;

impl RootHistory {
    pub closed spec fn is_empty(self) -> bool {
        self.publications@.len() == 0 && self.covered@.len() == 0
    }

    pub(super) proof fn empty_history(&self)
        requires self.is_empty(),
        ensures self.publications@.len() == 0, self.covered@.len() == 0,
    {}
}

impl RootCheckpoint {
    pub closed spec fn is_empty(self) -> bool {
        self.covered@.len() == 0 && self.publication is None
    }

    pub(super) proof fn empty_checkpoint(&self)
        requires self.is_empty(),
        ensures self.covered@.len() == 0, self.publication is None,
    {}
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RootHistory {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.is_empty()))]
    fn default() -> Self { Self { publications: Vec::new(), covered: Vec::new() } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for RootCheckpoint {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.is_empty()))]
    fn default() -> Self { Self { covered: Vec::new(), publication: None } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootCheckpoint {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == (super::publication::stored(self.publication, through) && opens(self.covered@, through)),
            out matches Some(history) ==> {
                &&& super::publication::ordered(history.publications@)
                &&& super::publication::tip(history.publications@) == self.publication
                &&& history.publications@.len() <= 1
                &&& history.covered@ == self.covered@
                &&& ordered(history.covered@)
            },
    ))]
    pub(super) fn open(&self, through: u64) -> Option<RootHistory> {
        let publications = super::publication::resume(self.publication, through)?;
        let covered = resume(&self.covered, through)?;
        Some(RootHistory { publications, covered })
    }
}

#[cfg(verus_keep_ghost)]
verus! {
impl CoveredRoot {
    pub(crate) open spec fn well_formed(self) -> bool {
        match self.evidence {
            Coverage::Log { publication, covered } => self.root.0 < publication < covered,
            Coverage::ImportedBirth => self.root.0 == 0,
            Coverage::Seal { object } => self.root.0 < u64::MAX && object != NO_ROOT,
        }
    }

    pub(crate) open spec fn control_seen(self, through: u64) -> bool {
        match self.evidence {
            Coverage::Log { covered, .. } => covered <= through,
            _ => true,
        }
    }

    pub(crate) open spec fn frozen(self, through: u64) -> bool {
        self.well_formed() && self.root.0 <= through && self.control_seen(through)
    }
}

pub(crate) open spec fn bound(database: u128, root: RegisteredRoot, installed: DurableRoot) -> bool {
    &&& installed.cursor().database().log_number() == database
    &&& installed.cursor().through().0 == root.0
    &&& root.0 < u64::MAX
    &&& installed.digest() != NO_ROOT
}

pub(crate) open spec fn ordered(s: Seq<CoveredRoot>) -> bool {
    &&& forall|i: int| 0 <= i < s.len() ==> #[trigger] s[i].well_formed()
    &&& forall|i: int, j: int| 0 <= i < j < s.len() ==>
        #[trigger] s[i].root.0 < #[trigger] s[j].root.0
}

pub(crate) open spec fn opens(s: Seq<CoveredRoot>, through: u64) -> bool {
    &&& ordered(s)
    &&& forall|i: int| 0 <= i < s.len() ==> #[trigger] s[i].frozen(through)
}

// lean-link: writer_opening = RTDB.Reclaim.WriterOpening.staging
pub(crate) open spec fn stage_root_spec<T>(root: (u64, T), head: u64) -> Option<(u64, T)> {
    if root.0 <= head { Some(root) } else { None }
}

pub(super) open spec fn prefix(s: Seq<CoveredRoot>, through: u64, n: int) -> bool {
    &&& 0 <= n <= s.len()
    &&& forall|i: int| 0 <= i < s.len() ==> (#[trigger] s[i].root.0 <= through) == (i < n)
}

proof fn extend(s: Seq<CoveredRoot>, next: CoveredRoot)
    requires
        ordered(s), next.well_formed(),
        s.len() == 0 || s.last().root.0 < next.root.0,
    ensures ordered(s.push(next)),
{
    let t = s.push(next);
    assert forall|i: int| 0 <= i < t.len() implies #[trigger] t[i].well_formed() by {
        if i < s.len() { assert(t[i] == s[i]); }
    }
    assert forall|i: int, j: int| 0 <= i < j < t.len() implies
        #[trigger] t[i].root.0 < #[trigger] t[j].root.0 by {
        assert(t[i] == s[i]);
        if j < s.len() { assert(t[j] == s[j]); }
        else {
            assert(t[j] == next);
            if i < s.len() - 1 { assert(s[i].root.0 < s.last().root.0); }
            else { assert(s[i] == s.last()); }
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CoveredRoot {
    /// The log installed the root, and the caller reads the catalog from its object.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == bound(database, root, *installed),
        out matches Some(record) ==> record.well_formed()
            && record == (CoveredRoot { root, evidence: Coverage::Seal { object: installed.digest() } }),
    ))]
    pub(crate) fn from_installed(database: u128, root: RegisteredRoot, installed: &DurableRoot) -> Option<Self> {
        let cursor = installed.cursor();
        if cursor.database() != DatabaseId::from_log_number(database) || cursor.through().0 != root.0
            || root.0 == u64::MAX || !names_root(&installed.digest())
        {
            return None;
        }
        Some(Self { root, evidence: Coverage::Seal { object: installed.digest() } })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.control_seen(through)))]
    pub(super) fn coverage_visible_at(&self, through: u64) -> bool {
        !matches!(self.evidence, Coverage::Log { covered, .. } if covered > through)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.well_formed()))]
    pub(crate) fn valid(self) -> bool {
        match self.evidence {
            Coverage::Log { publication, covered } => self.root.0 < publication && publication < covered,
            Coverage::ImportedBirth => self.root.0 == 0,
            Coverage::Seal { object } => self.root.0 < u64::MAX && names_root(&object),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == opens(records@, through),
        out matches Some(history) ==> history@ == records@ && ordered(history@),
))]
pub(super) fn resume(records: &[CoveredRoot], through: u64) -> Option<Vec<CoveredRoot>> {
    let mut history: Vec<CoveredRoot> = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= records@.len(),
            history@ == records@.take(i as int),
            opens(history@, through),
        decreases records@.len() - i,
    ))]
    while i < records.len() {
        let record = records[i];
        if !record.valid() || record.root.0 > through || !record.coverage_visible_at(through)
            || (i > 0 && history[i - 1].root.0 >= record.root.0)
        {
            #[cfg(verus_keep_ghost)]
            proof! {
                if opens(records@, through) {
                    assert(records@[i as int].frozen(through));
                    if i > 0 {
                        assert(history@[i - 1] == records@[i - 1]);
                        assert(records@[i - 1].root.0 < record.root.0);
                    }
                }
            }
            return None;
        }
        #[cfg(verus_keep_ghost)]
        proof! { extend(history@, record); }
        history.push(record);
        i += 1;
        #[cfg(verus_keep_ghost)]
        proof! { assert(history@ =~= records@.take(i as int)); }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(history@ =~= records@); }
    Some(history)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == entry.root.0))]
fn position(entry: &CoveredRoot) -> u64 { entry.root.0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(entries@),
    ensures prefix(entries@, cut, out as int),
))]
pub(super) fn past(entries: &[CoveredRoot], cut: u64) -> usize {
    #[cfg(verus_keep_ghost)]
    let mut inspected = verus_exec_expr! { Ghost(0nat) };
    super::search::past(
        entries, cut, position,
        #[cfg(verus_keep_ghost)] verus_exec_expr! { Ghost(|p: CoveredRoot| p.root.0) },
        #[cfg(verus_keep_ghost)] &mut inspected,
    )
}

// A fork limit restricts the image, independently of when it was covered.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(entries@),
    ensures
        out.is_none() == (forall|i: int| 0 <= i < entries@.len() ==> #[trigger] entries@[i].root.0 > cut),
        out matches Some(root) ==> root.0 <= cut
            && (exists|i: int| 0 <= i < entries@.len() && entries@[i].root == root)
            && (forall|i: int| 0 <= i < entries@.len() && #[trigger] entries@[i].root.0 <= cut ==>
                entries@[i].root.0 <= root.0),
))]
pub(super) fn newest(entries: &[CoveredRoot], cut: u64) -> Option<RegisteredRoot> {
    let end = past(entries, cut);
    if end == 0 { return None; }
    let root = entries[end - 1].root;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(entries@[end - 1].root == root);
        assert forall|i: int| 0 <= i < entries@.len() && #[trigger] entries@[i].root.0 <= cut implies
            entries@[i].root.0 <= root.0 by {
            if i < end - 1 { assert(entries@[i].root.0 < entries@[end - 1].root.0); }
        }
    }
    Some(root)
}

#[cfg(verus_keep_ghost)]
verus! {
/// No limit admits every cut.
pub(super) open spec fn admits(limit: Option<u64>, at: u64) -> bool {
    match limit { Some(limit) => at <= limit, None => true }
}
}

/// [`newest`] under a limit that a caller may not have.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(entries@),
    ensures
        out.is_none() == (forall|i: int| 0 <= i < entries@.len() ==> !admits(limit, #[trigger] entries@[i].root.0)),
        out matches Some(root) ==> admits(limit, root.0)
            && (exists|i: int| 0 <= i < entries@.len() && entries@[i].root == root)
            && (forall|i: int| 0 <= i < entries@.len() && admits(limit, #[trigger] entries@[i].root.0) ==>
                entries@[i].root.0 <= root.0),
))]
pub(super) fn newest_within(entries: &[CoveredRoot], limit: Option<u64>) -> Option<RegisteredRoot> {
    let cut = match limit { Some(limit) => limit, None => u64::MAX };
    #[cfg(verus_keep_ghost)]
    proof! { assert(forall|at: u64| #[trigger] admits(limit, at) == (at <= cut)); }
    newest(entries, cut)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn gap(s: Seq<CoveredRoot>, at: u64, n: int) -> bool {
    &&& 0 <= n <= s.len()
    &&& forall|i: int| 0 <= i < n ==> #[trigger] s[i].root.0 < at
    &&& forall|i: int| n <= i < s.len() ==> #[trigger] s[i].root.0 > at
}

pub(crate) open spec fn present(s: Seq<CoveredRoot>, root: RegisteredRoot) -> bool {
    exists|i: int| 0 <= i < s.len() && s[i].root == root
}

proof fn unique(s: Seq<CoveredRoot>, i: int, root: RegisteredRoot)
    requires ordered(s), 0 <= i < s.len(), s[i].root.0 == root.0,
    ensures present(s, root) == (s[i].root == root),
{
    if present(s, root) {
        let j = choose|j: int| 0 <= j < s.len() && s[j].root == root;
        assert(j == i);
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(entries@),
    ensures
        out matches Ok(i) ==> i < entries@.len() && entries@[i as int].root.0 == at,
        out matches Err(i) ==> gap(entries@, at, i as int),
))]
pub(super) fn find(entries: &[CoveredRoot], at: u64) -> Result<usize, usize> {
    let end = past(entries, at);
    if end > 0 && entries[end - 1].root.0 == at {
        return Ok(end - 1);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < end implies #[trigger] entries@[i].root.0 < at by {
            if i < end - 1 { assert(entries@[i].root.0 < entries@[end - 1].root.0); }
        }
    }
    Err(end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(entries@),
    ensures out == present(entries@, root),
))]
pub(super) fn contains(entries: &[CoveredRoot], root: RegisteredRoot) -> bool {
    let Ok(i) = find(entries, root.0) else { return false; };
    #[cfg(verus_keep_ghost)]
    proof! { unique(entries@, i as int, root); }
    entries[i].root.1 == root.1
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn holds<E: Copy>(s: Seq<CoveredRoot<E>>, at: u64, i: int) -> bool {
    0 <= i < s.len() && s[i].root.0 == at
}

pub(crate) open spec fn lookup<E: Copy>(s: Seq<CoveredRoot<E>>, at: u64) -> Option<CoveredRoot<E>> {
    if exists|i: int| holds(s, at, i) {
        Some(s[choose|i: int| holds(s, at, i)])
    } else {
        None
    }
}

pub(crate) proof fn found(s: Seq<CoveredRoot>, at: u64, i: int)
    requires ordered(s), holds(s, at, i),
    ensures lookup(s, at) == Some(s[i]),
{
    assert(exists|j: int| holds(s, at, j));
    let j = choose|j: int| holds(s, at, j);
    assert(i == j);
}

proof fn inclusion(a: Seq<CoveredRoot>, b: Seq<CoveredRoot>)
    requires
        ordered(a), ordered(b),
        forall|at: u64| #[trigger] lookup(a, at) == #[trigger] lookup(b, at),
    ensures a.len() <= b.len(), a.len() == b.len() ==> a == b,
{
    assert forall|i: int| 0 <= i < a.len() implies b.contains(#[trigger] a[i]) by {
        let at = a[i].root.0;
        found(a, at, i);
        assert(lookup(b, at) == Some(a[i]));
        let j = choose|j: int| holds(b, at, j);
        assert(b[j] == a[i]);
    }
    super::search::inclusion(a, b, |p: CoveredRoot| p.root.0);
}

pub(crate) proof fn extensional(a: Seq<CoveredRoot>, b: Seq<CoveredRoot>)
    requires
        ordered(a), ordered(b),
        forall|at: u64| #[trigger] lookup(a, at) == #[trigger] lookup(b, at),
    ensures a == b,
{
    inclusion(a, b);
    inclusion(b, a);
}

pub(crate) open spec fn installs(s: Seq<CoveredRoot>, t: Seq<CoveredRoot>, entry: CoveredRoot) -> bool {
    &&& ordered(t)
    &&& forall|at: u64| #[trigger] lookup(t, at) ==
        (if at == entry.root.0 { Some(entry) } else { lookup(s, at) })
}

pub(crate) open spec fn accepts(s: Seq<CoveredRoot>, entry: CoveredRoot) -> bool {
    match lookup(s, entry.root.0) {
        None => true,
        Some(old) => entry.evidence is Seal || old.evidence is Seal || old.root == entry.root,
    }
}

pub(crate) open spec fn writes(s: Seq<CoveredRoot>, entry: CoveredRoot) -> bool {
    entry.evidence is Seal || lookup(s, entry.root.0) is None
}

pub(crate) proof fn inserted(s: Seq<CoveredRoot>, i: int, entry: CoveredRoot)
    requires ordered(s), entry.well_formed(), gap(s, entry.root.0, i),
    ensures
        lookup(s, entry.root.0) is None,
        installs(s, s.insert(i, entry), entry),
{
    assert forall|k: int| !holds(s, entry.root.0, k) by {}
    let t = s.insert(i, entry);
    assert forall|j: int| 0 <= j < t.len() implies #[trigger] t[j].well_formed() by {
        if j != i { assert(s[if j < i { j } else { j - 1 }].well_formed()); }
    }
    assert forall|j: int, k: int| 0 <= j < k < t.len() implies
        #[trigger] t[j].root.0 < #[trigger] t[k].root.0 by {
        if j != i && k != i {
            let a = if j < i { j } else { j - 1 };
            let b = if k < i { k } else { k - 1 };
            assert(s[a].root.0 < s[b].root.0);
        } else if j == i { assert(s[k - 1].root.0 > entry.root.0); }
        else { assert(s[j].root.0 < entry.root.0); }
    }
    assert(ordered(t));
    assert forall|at: u64| #[trigger] lookup(t, at) ==
        (if at == entry.root.0 { Some(entry) } else { lookup(s, at) }) by {
        if at == entry.root.0 {
            found(t, at, i);
        } else if exists|j: int| holds(s, at, j) {
            let j = choose|j: int| holds(s, at, j);
            let k = if j < i { j } else { j + 1 };
            assert(t[k] == s[j]);
            found(s, at, j);
            found(t, at, k);
        } else if exists|k: int| holds(t, at, k) {
            let k = choose|k: int| holds(t, at, k);
            assert(k != i);
            let j = if k < i { k } else { k - 1 };
            assert(holds(s, at, j));
        }
    }
}

proof fn replaced(s: Seq<CoveredRoot>, i: int, entry: CoveredRoot)
    requires ordered(s), entry.well_formed(), holds(s, entry.root.0, i),
    ensures installs(s, s.update(i, entry), entry),
{
    let t = s.update(i, entry);
    assert forall|j: int| 0 <= j < t.len() implies #[trigger] t[j].well_formed() by {
        if j != i { assert(t[j] == s[j]); }
    }
    assert forall|j: int, k: int| 0 <= j < k < t.len() implies
        #[trigger] t[j].root.0 < #[trigger] t[k].root.0 by {
        assert(s[j].root.0 < s[k].root.0);
    }
    assert(ordered(t));
    assert forall|at: u64| #[trigger] lookup(t, at) ==
        (if at == entry.root.0 { Some(entry) } else { lookup(s, at) }) by {
        if at == entry.root.0 {
            found(t, at, i);
        } else if exists|j: int| holds(s, at, j) {
            let j = choose|j: int| holds(s, at, j);
            found(s, at, j);
            found(t, at, j);
        } else if exists|j: int| holds(t, at, j) {
            let j = choose|j: int| holds(t, at, j);
            assert(holds(s, at, j));
        }
    }
}
}

// The first log observation stays in place. Only an installed seal
// replaces a winner, including a rival replayed before its predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(old(entries)@), entry.well_formed(),
        entry.evidence is Seal || entry.evidence is Log,
    ensures
        out == accepts(old(entries)@, entry),
        ordered(final(entries)@),
        if writes(old(entries)@, entry) {
            installs(old(entries)@, final(entries)@, entry)
        } else { final(entries)@ == old(entries)@ },
))]
fn apply(entries: &mut Vec<CoveredRoot>, entry: CoveredRoot) -> bool {
    match find(entries, entry.root.0) {
        Err(i) => {
            #[cfg(verus_keep_ghost)]
            proof! { inserted(entries@, i as int, entry); }
            entries.insert(i, entry);
            true
        }
        Ok(i) => {
            #[cfg(verus_keep_ghost)]
            proof! { found(entries@, entry.root.0, i as int); }
            if matches!(entry.evidence, Coverage::Seal { .. }) {
                #[cfg(verus_keep_ghost)]
                proof! { replaced(entries@, i as int, entry); }
                entries[i] = entry;
                true
            } else {
                let old = &entries[i];
                matches!(old.evidence, Coverage::Seal { .. }) || old.root.1 == entry.root.1
            }
        }
    }
}

/// A pending upload belongs to this applied prefix and keeps its exact catalog identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == stage_root_spec(root, head)))]
pub(crate) fn stage_root<T>(root: (u64, T), head: u64) -> Option<(u64, T)> {
    if root.0 > head { None } else { Some(root) }
}

#[cfg(verus_keep_ghost)]
verus! {
impl RootHistory {
    pub closed spec fn is_imported_birth(self, catalog: [u8; 32]) -> bool {
        &&& self.publications@.len() == 0
        &&& self.covered@.len() == 1
        &&& self.covered@[0].root == (0u64, catalog)
        &&& self.covered@[0].evidence == Coverage::ImportedBirth
        &&& opens(self.covered@, 0)
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootHistory {
    /// An imported image establishes one physical basis without a local publication.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.is_imported_birth(catalog),
    ))]
    pub fn imported_birth(catalog: [u8; 32]) -> Self {
        let mut covered = Vec::new();
        let birth = CoveredRoot { root: (0, catalog), evidence: Coverage::ImportedBirth };
        #[cfg(verus_keep_ghost)]
        proof! { extend(covered@, birth); }
        covered.push(birth);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int| 0 <= i < covered@.len() implies #[trigger] covered@[i].frozen(0) by {
                assert(i == 0);
            }
        }
        Self { publications: Vec::new(), covered }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.covered@))]
    pub(crate) fn winners(&self) -> &[CoveredRoot] { &self.covered }

    /// The register must agree with the exact covered image, including its catalog.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ordered(self.covered@),
        ensures out <==> (newest matches Some(root) && present(self.covered@, root) && winner != Some(root)),
    ))]
    pub(crate) fn overtaken(&self, newest: Option<RegisteredRoot>, winner: Option<RegisteredRoot>) -> bool {
        let Some(root) = newest else { return false; };
        if !contains(&self.covered, root) { return false; }
        let Some(held) = winner else { return true; };
        held.0 != root.0 || held.1 != root.1
    }

    /// A root without its publication in the replay still needs the register's hold.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires ordered(self.covered@),
        ensures out == match newest {
            Some(root) => if present(self.covered@, root) { None } else { Some(root) },
            None => None,
        },
    ))]
    pub(crate) fn uncovered_root(&self, newest: Option<RegisteredRoot>) -> Option<RegisteredRoot> {
        let root = newest?;
        if contains(&self.covered, root) { None } else { Some(root) }
    }

    /// Only an installed predecessor can replace replayed evidence.
    /// Keep the catalog and its object together through the update.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires ordered(old(self).covered@), record.well_formed(),
        ensures
            final(self).publications@ == old(self).publications@,
            if record.evidence is Seal {
                installs(old(self).covered@, final(self).covered@, record)
            } else { *final(self) == *old(self) },
    ))]
    pub(crate) fn resume_seal(&mut self, record: CoveredRoot) {
        if matches!(record.evidence, Coverage::Seal { .. }) {
            let _ = apply(&mut self.covered, record);
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires ordered(old(entries)@),
    ensures
        out == (root.0 < publication < at
            && super::publication::tip(published@) == Some((publication, root))
            && accepts(old(entries)@,
                CoveredRoot { root, evidence: Coverage::Log { publication, covered: at } })),
        ordered(final(entries)@),
        if out && lookup(old(entries)@, root.0) is None {
            installs(old(entries)@, final(entries)@,
                CoveredRoot { root, evidence: Coverage::Log { publication, covered: at } })
        } else { final(entries)@ == old(entries)@ },
))]
pub(super) fn cover(
    entries: &mut Vec<CoveredRoot>, published: &[super::publication::Publication],
    at: u64, publication: u64, root: RegisteredRoot,
) -> bool {
    let record = CoveredRoot { root, evidence: Coverage::Log { publication, covered: at } };
    if !record.valid() || !super::publication::refers_to(published, (publication, root)) {
        return false;
    }
    apply(entries, record)
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn survives(s: Seq<CoveredRoot>, first: u64, at: u64) -> bool {
    at >= first || (s.len() > 0 && s.last().root.0 == at)
}

proof fn suffix(s: Seq<CoveredRoot>, first: u64, k: int)
    requires
        ordered(s), 0 <= k <= s.len(),
        forall|i: int| 0 <= i < s.len() ==> (i >= k) ==
            (#[trigger] s[i].root.0 >= first || i + 1 == s.len()),
    ensures
        ordered(s.skip(k)),
        forall|at: u64| #[trigger] lookup(s.skip(k), at) ==
            (if survives(s, first, at) { lookup(s, at) } else { None }),
{
    let t = s.skip(k);
    assert forall|i: int| 0 <= i < t.len() implies #[trigger] t[i].well_formed() by {
        assert(t[i] == s[k + i]);
    }
    assert forall|i: int, j: int| 0 <= i < j < t.len() implies
        #[trigger] t[i].root.0 < #[trigger] t[j].root.0 by {
        assert(s[k + i].root.0 < s[k + j].root.0);
    }
    assert(ordered(t));
    assert forall|at: u64| #[trigger] lookup(t, at) ==
        (if survives(s, first, at) { lookup(s, at) } else { None }) by {
        if exists|i: int| holds(t, at, i) {
            let i = choose|i: int| holds(t, at, i);
            assert(t[i] == s[k + i]);
            found(t, at, i);
            found(s, at, k + i);
            assert(survives(s, first, at));
        } else if survives(s, first, at) && (exists|i: int| holds(s, at, i)) {
            let i = choose|i: int| holds(s, at, i);
            if i + 1 < s.len() { assert(s[i].root.0 < s.last().root.0); }
            assert(i >= k);
            assert(holds(t, at, i - k));
        }
    }
}
}

// The latest covered basis is retained even when every basis is older
// than the opening. Obsolete earlier bases are no longer fork candidates.
#[cfg_attr(verus_keep_ghost, verus_spec(
    requires ordered(old(entries)@),
    ensures
        ordered(final(entries)@),
        forall|at: u64| #[trigger] lookup(final(entries)@, at) ==
            (if survives(old(entries)@, super::publication::first_cut(floor), at) {
                lookup(old(entries)@, at)
            } else { None }),
))]
pub(super) fn trim(entries: &mut Vec<CoveredRoot>, floor: u64) {
    if floor <= 1 || entries.is_empty() { return; }
    let end = past(entries, floor - 2);
    let removed = end.min(entries.len() - 1);
    if removed > 0 {
        entries.copy_within(removed.., 0);
        entries.truncate(entries.len() - removed);
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        let s = old(entries)@;
        assert(entries@ =~= s.skip(removed as int));
        suffix(s, super::publication::first_cut(floor), removed as int);
    }
}
