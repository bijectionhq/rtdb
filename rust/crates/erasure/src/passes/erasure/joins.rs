//! Whether a database that joined an erase's scope during a pass was born holding nothing the erase covers.
//!
//! The pass did not walk it, so its birth root has to answer. What the pass proved of the database that owned that root
//! answers for two kinds of root: those it saw retained and resolved, and every root published after the newest one it
//! walked, since the history had resolved the erase by then. Any other root may have been released before the walk with
//! its rows still in it.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a birth root at position `at` holds nothing the erase covers. `walked` tells that a pass proved something of
/// the root's owner, `newest` is the position of the owner's newest root at that walk, absent where it had published
/// none, and `held` tells that this very root was among those the walk proved.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (walked && (held || match newest { None => true, Some(newest) => newest < at })),
))]
pub(super) fn starts_clean(walked: bool, newest: Option<u64>, held: bool, at: u64) -> bool {
    if !walked { return false; }
    if held { return true; }
    match newest {
        None => true,
        Some(newest) => newest < at,
    }
}

/// The root a walk opened: the newest one its database could still read, and whether the database published it or was
/// born on it. `resolved` tells that its image has resolved the erase.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(super) struct OpenedRoot {
    pub(super) at: u64,
    pub(super) digest: [u8; 32],
    pub(super) published: bool,
    pub(super) resolved: bool,
}

/// One root the listing of a walk returned.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy)]
pub(super) struct ListedRoot {
    pub(super) at: u64,
    pub(super) digest: [u8; 32],
    /// The walked database published it.
    pub(super) own: bool,
    /// It owes no erase its family resolved before it.
    pub(super) settled: bool,
    /// Its image was read and has resolved the erase.
    pub(super) resolved: bool,
}

/// What one walk proves of its database, as [`crate::progress::Walk`] records it. Only [`collect`] makes one.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) struct Collected {
    newest: Option<u64>,
    held: Vec<(u64, [u8; 32])>,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Collected {
        pub(super) closed spec fn newest_root(self) -> Option<u64> { self.newest }

        pub(super) closed spec fn proven(self) -> Seq<(u64, [u8; 32])> { self.held@ }
    }

    pub(super) open spec fn readable(root: ListedRoot, through: u64) -> bool {
        root.own && root.settled && root.at <= through
    }

    pub(super) open spec fn proves(root: ListedRoot, through: u64) -> bool { readable(root, through) && root.resolved }

    pub(super) open spec fn named(root: ListedRoot) -> (u64, [u8; 32]) { (root.at, root.digest) }

    /// `held` names the opened root, each of the first `read` listed roots that proves itself, and no other.
    pub(super) open spec fn collected(
        held: Seq<(u64, [u8; 32])>, opened: OpenedRoot, listed: Seq<ListedRoot>, read: int,
    ) -> bool {
        &&& held.contains((opened.at, opened.digest))
        &&& forall|i: int| 0 <= i < read && proves(#[trigger] listed[i], opened.at) ==> held.contains(named(listed[i]))
        &&& forall|root: (u64, [u8; 32])| #[trigger] held.contains(root) ==> root == (opened.at, opened.digest)
            || exists|i: int| 0 <= i < read && proves(#[trigger] listed[i], opened.at) && root == named(listed[i])
    }

    proof fn a_push_adds_one(held: Seq<(u64, [u8; 32])>, last: (u64, [u8; 32]))
        ensures
            held.push(last).contains(last),
            forall|root: (u64, [u8; 32])| #[trigger] held.contains(root) ==> held.push(last).contains(root),
            forall|root: (u64, [u8; 32])| #[trigger] held.push(last).contains(root) ==> root == last || held.contains(root),
    {
        let next = held.push(last);
        assert(next[held.len() as int] == last);
        assert forall|root: (u64, [u8; 32])| #[trigger] held.contains(root) implies next.contains(root) by {
            let i = choose|i: int| 0 <= i < held.len() && held[i] == root;
            assert(next[i] == root);
        }
        assert forall|root: (u64, [u8; 32])| #[trigger] next.contains(root) implies root == last || held.contains(root) by {
            let i = choose|i: int| 0 <= i < next.len() && next[i] == root;
            if i < held.len() { assert(held[i] == root); }
        }
    }
}

impl ListedRoot {
    /// Whether the walk has to read this root's image: another root is none the walk may name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == readable(*self, through)))]
    pub(super) fn is_readable(&self, through: u64) -> bool { self.own && self.settled && self.at <= through }
}

/// What a walk that opened `opened` and listed `listed` proves, or `None` while the opened image has not resolved the
/// erase. It names every listed root whose image has resolved it and no other root, and as newest only the root it opened:
/// a root published after that one was written with the erase resolved.
/// A database that has published none is proven whole, since every root of its own is still to come.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.is_some() == opened.resolved,
        out matches Some(walk) ==> {
            &&& walk.newest_root() == (if opened.published { Some(opened.at) } else { None::<u64> })
            &&& !opened.published ==> walk.proven().len() == 0
            &&& opened.published ==> collected(walk.proven(), *opened, listed@, listed@.len() as int)
        },
))]
pub(super) fn collect(opened: &OpenedRoot, listed: &[ListedRoot]) -> Option<Collected> {
    if !opened.resolved { return None; }
    let mut held: Vec<(u64, [u8; 32])> = Vec::new();
    if !opened.published { return Some(Collected { newest: None, held }); }
    #[cfg(verus_keep_ghost)]
    proof! {
        a_push_adds_one(held@, (opened.at, opened.digest));
        assert forall|root: (u64, [u8; 32])| !(#[trigger] held@.contains(root)) by {}
    }
    held.push((opened.at, opened.digest));
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            read <= listed@.len(),
            collected(held@, *opened, listed@, read as int),
        decreases listed@.len() - read,
    ))]
    while read < listed.len() {
        let root = listed[read];
        if root.is_readable(opened.at) && root.resolved {
            #[cfg(verus_keep_ghost)]
            proof! { a_push_adds_one(held@, named(root)); }
            held.push((root.at, root.digest));
        }
        read += 1;
    }
    Some(Collected { newest: Some(opened.at), held })
}

#[cfg(not(verus_keep_ghost))]
impl From<Collected> for crate::progress::Walk {
    fn from(walk: Collected) -> Self { Self { newest: walk.newest, held: walk.held.into_iter().collect() } }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::progress::Walk;

    #[test]
    fn a_walk_names_the_resolved_roots_of_its_own_database_and_no_other() {
        let opened = OpenedRoot { at: 9, digest: [9; 32], published: true, resolved: true };
        let good = ListedRoot { at: 4, digest: [4; 32], own: true, settled: true, resolved: true };
        let listed = [
            good,
            ListedRoot { at: 5, digest: [5; 32], own: false, ..good },
            ListedRoot { at: 6, digest: [6; 32], settled: false, ..good },
            ListedRoot { at: 7, digest: [7; 32], resolved: false, ..good },
            ListedRoot { at: 10, digest: [10; 32], ..good },
        ];
        let walk = Walk::from(collect(&opened, &listed).unwrap());
        assert_eq!(walk, Walk { newest: Some(9), held: [(9, [9; 32]), (4, [4; 32])].into() });
        assert!(collect(&OpenedRoot { resolved: false, ..opened }, &listed).is_none(), "its history can still publish a covered root");
        let unpublished = Walk::from(collect(&OpenedRoot { published: false, ..opened }, &listed).unwrap());
        assert_eq!(unpublished, Walk::default(), "every root of its own is still to come");
    }

    #[test]
    fn only_a_proven_or_later_root_starts_clean() {
        assert!(!starts_clean(false, None, true, 9), "nothing is proved of a database no pass walked");
        assert!(starts_clean(true, Some(7), false, 8));
        assert!(starts_clean(true, Some(7), true, 3));
        assert!(!starts_clean(true, Some(7), false, 7), "another root at the same position can be the one it replaced");
        assert!(!starts_clean(true, Some(7), false, 3), "a root released before the walk was never read");
        assert!(starts_clean(true, None, false, 1), "it had published nothing, so every root of its own is later");
    }
}
