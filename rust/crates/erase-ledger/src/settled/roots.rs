//! Which roots of a database hold nothing of any settled erase.
//!
//! The marker of a settled erase says for each database of the family which roots its review admitted, and from which log
//! position on every later root counts. A review looks at its own erase only. So it admits a root only if the marker before it
//! did, and then one marker speaks for every erase through its own.
//!
//! A database that no marker names was born after it, and is judged by the root that it was born on ([`Kept::born`]).
//!
//! That a review read each kept root, and that the register named a later root as published after the marker was read, stays
//! with the callers.
//!
//! Verus area `settled_erases`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A root of one database, by its log position and the digest of its top page.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
pub struct Root {
    pub at: u64,
    pub digest: [u8; 32],
}

/// No upload of a database that can lack the mask of the erase under review is open any more, and an audit judged each root
/// that it owes. So a root that it publishes from now on holds nothing of that erase, unless a root that it comes from does.
///
/// That is what an erase with an archived receipt relies on where no root is owed to it any more. Only the review of the
/// images makes this value, and without one a marker says nothing of later roots.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct NoOlderUploads(());

/// What a marker says of the roots of one database. Only [`Kept::born`] and [`carried`] make one.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
pub struct Kept {
    /// The roots that the review read and admitted.
    roots: Vec<Root>,
    /// The first log position of the roots that the database published after the review. `None` says nothing of them.
    later_from: Option<u64>,
}

/// The root of `database` holds nothing that an erase through `through` took from its files. Only [`RootPastErases::of`] makes one.
///
/// A learned model that a fork trained itself from such a unit went with the erase of its own by which the fork resolved this
/// one. The rows of that erase name the model, and an opening always reads the rows of models.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct RootPastErases {
    database: [u8; 16],
    root: Root,
    through: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn same(one: Root, other: Root) -> bool {
    one.at == other.at && one.digest@ == other.digest@
}

/// One of the first `end` of `roots` is `root`.
pub open spec fn named(roots: Seq<Root>, end: int, root: Root) -> bool {
    exists|i: int| 0 <= i < end && same(#[trigger] roots[i], root)
}

impl Kept {
    pub closed spec fn listed(self) -> Seq<Root> { self.roots@ }

    pub closed spec fn from(self) -> Option<u64> { self.later_from }

    pub open spec fn is_admitted(self, root: Root) -> bool {
        named(self.listed(), self.listed().len() as int, root) || (self.from() matches Some(from) && from <= root.at)
    }
}

impl RootPastErases {
    pub closed spec fn owner(self) -> Seq<u8> { self.database@ }

    pub closed spec fn of_root(self) -> Root { self.root }

    pub closed spec fn last(self) -> u64 { self.through }
}

#[verifier::opaque]
closed spec fn carried_kept(before: Kept, read: Seq<Root>, next: int, roots: Seq<Root>) -> bool {
    forall|k: int| 0 <= k < roots.len() ==> named(read, next, #[trigger] roots[k]) && before.is_admitted(roots[k])
}

#[verifier::opaque]
closed spec fn carried_read(before: Kept, read: Seq<Root>, next: int, roots: Seq<Root>) -> bool {
    forall|i: int| 0 <= i < next && before.is_admitted(#[trigger] read[i]) ==> named(roots, roots.len() as int, read[i])
}

proof fn carried_empty(before: Kept, read: Seq<Root>, roots: Seq<Root>)
    requires roots.len() == 0,
    ensures carried_kept(before, read, 0, roots), carried_read(before, read, 0, roots),
{
    reveal(carried_kept);
    reveal(carried_read);
}

proof fn carried_step_push(before: Kept, read: Seq<Root>, next: int, old: Seq<Root>, roots: Seq<Root>)
    requires
        0 <= next < read.len(),
        before.is_admitted(read[next]),
        roots == old.push(read[next]),
        carried_kept(before, read, next, old),
        carried_read(before, read, next, old),
    ensures
        carried_kept(before, read, next + 1, roots),
        carried_read(before, read, next + 1, roots),
{
    reveal(carried_kept);
    reveal(carried_read);
    assert forall|k: int| 0 <= k < roots.len() implies named(read, next + 1, #[trigger] roots[k]) && before.is_admitted(roots[k]) by {
        if k < old.len() {
            assert(roots[k] == old[k]);
            let i = choose|i: int| 0 <= i < next && same(#[trigger] read[i], old[k]);
            assert(0 <= i < next + 1 && same(read[i], roots[k]));
        } else {
            assert(same(read[next], roots[k]));
        }
    }
    assert forall|i: int| 0 <= i < next + 1 && before.is_admitted(#[trigger] read[i]) implies named(roots, roots.len() as int, read[i]) by {
        if i < next {
            let k = choose|k: int| 0 <= k < old.len() && same(#[trigger] old[k], read[i]);
            assert(same(roots[k], read[i]));
        } else {
            assert(same(roots[old.len() as int], read[i]));
        }
    }
}

proof fn carried_step_skip(before: Kept, read: Seq<Root>, next: int, roots: Seq<Root>)
    requires
        0 <= next < read.len(),
        !before.is_admitted(read[next]),
        carried_kept(before, read, next, roots),
        carried_read(before, read, next, roots),
    ensures
        carried_kept(before, read, next + 1, roots),
        carried_read(before, read, next + 1, roots),
{
    reveal(carried_kept);
    reveal(carried_read);
    assert forall|k: int| 0 <= k < roots.len() implies named(read, next + 1, #[trigger] roots[k]) && before.is_admitted(roots[k]) by {
        let i = choose|i: int| 0 <= i < next && same(#[trigger] read[i], roots[k]);
        assert(0 <= i < next + 1 && same(read[i], roots[k]));
    }
}

proof fn carried_done(before: Kept, read: Seq<Root>, roots: Seq<Root>)
    requires carried_kept(before, read, read.len() as int, roots), carried_read(before, read, read.len() as int, roots),
    ensures
        forall|k: int| 0 <= k < roots.len() ==> named(read, read.len() as int, #[trigger] roots[k]) && before.is_admitted(roots[k]),
        forall|i: int| 0 <= i < read.len() && before.is_admitted(#[trigger] read[i]) ==> named(roots, roots.len() as int, read[i]),
{
    reveal(carried_kept);
    reveal(carried_read);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (one@ == other@)))]
fn is_same<const N: usize>(one: &[u8; N], other: &[u8; N]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            one@.len() == N, other@.len() == N, i <= N,
            forall|j: int| 0 <= j < i ==> (#[trigger] one@[j]) == other@[j],
        decreases N - i,
    ))]
    while i < N {
        if one[i] != other[i] { return false; }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(one@ =~= other@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl NoOlderUploads {
    /// `writing` says that a fork attempt can still upload, `judged` tells of each pending and each owed root whether an audit
    /// judged it, and `open` says that an upload which no root names can still hold what the erase covers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out is Some <==> !writing && !open && forall|i: int| 0 <= i < judged@.len() ==> #[trigger] judged@[i],
    ))]
    pub fn of(writing: bool, judged: &[bool], open: bool) -> Option<Self> {
        if writing || open { return None; }
        let mut read: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                read <= judged@.len(),
                forall|i: int| 0 <= i < read ==> #[trigger] judged@[i],
            decreases judged@.len() - read,
        ))]
        while read < judged.len() {
            if !judged[read] { return None; }
            read += 1;
        }
        Some(Self(()))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kept {
    /// What is known of the roots of a database that no marker names. `clean` says that it was born with no rows, or on a root
    /// that the marker admits. Every root of its own came after that.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.listed().len() == 0,
            out.from() == (if clean { Some(0u64) } else { None::<u64> }),
    ))]
    pub fn born(clean: bool) -> Self {
        Self { roots: Vec::new(), later_from: if clean { Some(0) } else { None } }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == named(self.listed(), self.listed().len() as int, *root)))]
    fn lists(&self, root: &Root) -> bool {
        let mut read: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                read <= self.roots@.len(),
                self.listed() == self.roots@,
                !named(self.roots@, read as int, *root),
            decreases self.roots@.len() - read,
        ))]
        while read < self.roots.len() {
            if self.roots[read].at == root.at && is_same(&self.roots[read].digest, &root.digest) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(same(self.roots@[read as int], *root)); }
                return true;
            }
            read += 1;
        }
        false
    }

    /// Whether the marker admits `root`, which was kept at its review or published later.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.is_admitted(*root)))]
    pub fn admits(&self, root: &Root) -> bool {
        self.lists(root) || match self.later_from { Some(from) => from <= root.at, None => false }
    }
}

/// What the next marker says of a database, whose review read the kept roots `read` and found each one clean of its own erase.
/// `before` is what the marker before says of it, or [`Kept::born`]. A root that `before` does not admit stays out, and then
/// nothing is said of the later roots either, because one of them can name its files.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|k: int| 0 <= k < out.listed().len() ==>
            named(read@, read@.len() as int, #[trigger] out.listed()[k]) && before.is_admitted(out.listed()[k]),
        forall|i: int| 0 <= i < read@.len() && before.is_admitted(#[trigger] read@[i])
            ==> named(out.listed(), out.listed().len() as int, read@[i]),
        read@.len() == 0 ==> out.from() == before.from(),
        read@.len() > 0 ==> (out.from() matches Some(from) ==>
            forall|i: int| 0 <= i < read@.len() ==> before.is_admitted(#[trigger] read@[i]) && read@[i].at < from),
))]
#[cfg_attr(verus_keep_ghost, verifier::spinoff_prover)]
pub fn carried(before: &Kept, read: &[Root], _uploads: NoOlderUploads) -> Kept {
    let mut roots: Vec<Root> = Vec::new();
    let mut newest: Option<u64> = None;
    let mut whole = true;
    let mut next: usize = 0;
    #[cfg(verus_keep_ghost)]
    proof! { carried_empty(*before, read@, roots@); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= read@.len(),
            newest is None <==> next == 0,
            carried_kept(*before, read@, next as int, roots@),
            carried_read(*before, read@, next as int, roots@),
            whole ==> forall|i: int| 0 <= i < next ==> before.is_admitted(#[trigger] read@[i]),
            newest matches Some(at) ==> forall|i: int| 0 <= i < next ==> (#[trigger] read@[i]).at <= at,
        decreases read@.len() - next,
    ))]
    while next < read.len() {
        let root = read[next];
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost old = roots@; }
        if before.admits(&root) {
            roots.push(root);
            #[cfg(verus_keep_ghost)]
            proof! { carried_step_push(*before, read@, next as int, old, roots@); }
        } else {
            whole = false;
            #[cfg(verus_keep_ghost)]
            proof! { carried_step_skip(*before, read@, next as int, roots@); }
        }
        newest = match newest { Some(at) if at > root.at => Some(at), _ => Some(root.at) };
        next += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { carried_done(*before, read@, roots@); }
    let later_from = match newest {
        None => before.later_from,
        Some(at) if whole && at < u64::MAX => Some(at + 1),
        Some(_) => None,
    };
    Kept { roots, later_from }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootPastErases {
    /// `kept` is what the marker of the erase at `through` says of `database`. `published` says that the register named `root` as
    /// published when it was asked, which was after that marker was read. A root that the marker lists needs no such word.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> kept.is_admitted(root)
                && (published || named(kept.listed(), kept.listed().len() as int, root)),
            out matches Some(past) ==> past.owner() == database@ && past.of_root() == root && past.last() == through,
    ))]
    pub fn of(database: [u8; 16], root: Root, through: u64, kept: &Kept, published: bool) -> Option<Self> {
        if kept.lists(&root) || (published && kept.admits(&root)) { Some(Self { database, root, through }) } else { None }
    }

    /// The last erase that it speaks of, where it is about `root` of `database` and no other root.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (if self.owner() == database@ && same(self.of_root(), *root) { Some(self.last()) } else { None::<u64> }),
    ))]
    pub fn through(&self, database: &[u8; 16], root: &Root) -> Option<u64> {
        if is_same(&self.database, database) && self.root.at == root.at && is_same(&self.root.digest, &root.digest) {
            Some(self.through)
        } else {
            None
        }
    }
}
