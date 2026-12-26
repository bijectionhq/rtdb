
//! Which stored root counts: what a read of one says, whether its checkpoint is its own, and whose files a birth reads.
//!
//! A database starts again from a stored root, so a wrong answer here loses the records above another one. Two rules hold in
//! every step. A root that can't be read is told as unread and never as absent. And a root counts only with the evidence that
//! names it: its own checkpoint, the register, or the reference of the birth that reads it.
//!
//! `verification/verus/root_evidence` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A root as a register names it: its position and the digest of its catalog.
pub(super) type Identity = (u64, [u8; 32]);

/// Return the exact filtered image for this parent and child.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match image {
        Some((owner, value)) => if recorded == parent && owner == child { Some(value) } else { None },
        None => None,
    },
))]
pub(super) fn filtered_birth<T>(recorded: u128, parent: u128, child: u128, image: Option<(u128, T)>) -> Option<T> {
    if recorded != parent { return None; }
    match image {
        Some((owner, value)) if owner == child => Some(value),
        _ => None,
    }
}

/// A loss successor can hold a filtered image without keeping a selection of its own.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match selection {
        Some((bytes, value)) => if bytes > 0 { Some(value) } else { None },
        None => None,
    },
))]
pub(super) fn staged_image<T>(selection: Option<(usize, T)>) -> Option<T> {
    match selection {
        Some((bytes, value)) if bytes != 0 => Some(value),
        _ => None,
    }
}

/// Only an unreadable unit certifies that a failed opening or puncture is already settled.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reply {
        Ok(opening) => Ok(opening is Some),
        Err((gone, error)) => if gone { Ok(false) } else { Err(error) },
    },
))]
pub(super) fn staged_opening<B, E>(reply: Result<Option<B>, (bool, E)>) -> Result<bool, E> {
    match reply {
        Ok(opening) => Ok(opening.is_some()),
        Err((true, _)) => Ok(false),
        Err((false, error)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match reply {
        Ok(()) => Ok(()),
        Err((gone, error)) => if gone { Ok(()) } else { Err(error) },
    },
))]
pub(super) fn staged_puncture<E>(reply: Result<(), (bool, E)>) -> Result<(), E> {
    match reply {
        Ok(()) | Err((true, _)) => Ok(()),
        Err((false, error)) => Err(error),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (left == right)))]
pub(super) fn same_root(left: Identity, right: Identity) -> bool {
    let same = left.1 == right.1;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(left.1 =~= right.1); } }
    left.0 == right.0 && same
}

/// What the store answered for one named object.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Read<B, E> {
    Bytes(B),
    /// Collection closed its name, so files that it names can be gone.
    Closed,
    /// The store holds no such object.
    Missing(E),
    /// Nobody knows whether the store holds it.
    Failed(E),
}

/// What the read says to a caller that has the name from a listing.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) enum Listed<B, E> {
    Open(B),
    /// The object is gone, with the reason that the store gave.
    Gone(Option<E>),
    Unread(E),
}

/// `gone_since` says that the caller takes an object that is missing now as one that left after the listing. A search for the
/// newest root of a database does not: its answer would pass over a root that a stale listing still names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Open <==> read is Bytes,
    out matches Listed::Open(b) ==> read matches Read::Bytes(r) && b == r,
    out is Gone <==> read is Closed || (read is Missing && gone_since),
    read is Failed ==> out is Unread,
))]
pub(super) fn listed<B, E>(read: Read<B, E>, gone_since: bool) -> Listed<B, E> {
    match read {
        Read::Bytes(bytes) => Listed::Open(bytes),
        Read::Closed => Listed::Gone(None),
        Read::Missing(error) => if gone_since { Listed::Gone(Some(error)) } else { Listed::Unread(error) },
        Read::Failed(error) => Listed::Unread(error),
    }
}

/// Whether a search that found no root may say that there is none. The head of a log names one root alone, so only a search
/// of the store can say it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Absent <==> searched))]
pub(super) fn nothing_found(searched: bool) -> Nothing {
    if searched { Nothing::Absent } else { Nothing::Unread }
}

/// What it means that a search found no root.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) enum Nothing {
    Absent,
    Unread,
}

/// Whether a read of a root that gave no answer is made once more. It is never made a third time, so the caller hears that the
/// root is unread and holds one of the few read permits for a bounded time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (reads_made < 2 && can_pass)))]
pub(super) fn reads_again(reads_made: u32, can_pass: bool) -> bool { reads_made < 2 && can_pass }

/// What a checkpoint beside a root is to it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Beside {
    Own,
    /// It names another position or other bytes.
    Foreign,
    /// The root is on a birth basis.
    Absent,
}

/// `checkpoint` is the position it certifies and whether its digest is that of the root's bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Own <==> checkpoint == Some((at, true)),
    out is Absent <==> checkpoint is None,
))]
pub(super) fn beside(checkpoint: Option<(u64, bool)>, at: u64) -> Beside {
    match checkpoint {
        Some((through, names_bytes)) => if through == at && names_bytes { Beside::Own } else { Beside::Foreign },
        None => Beside::Absent,
    }
}

/// Whether a database still owns the root whose object was not found, by the records read after the search. While it does, the
/// durable point can't be placed: a fork child can be born from that root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (newest == Some(searched))))]
pub(super) fn still_owned(searched: Identity, newest: Option<Identity>) -> bool {
    match newest { Some(root) => same_root(root, searched), None => false }
}

/// Whether the object of a root can still be put by a writer of `epoch`. `register` is the register's epoch and whether it
/// supplies the root. Without a register, nothing released it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (register is None || ((register->0).0 <= epoch && (register->0).1)),
))]
pub(super) fn can_put(register: Option<(u64, bool)>, epoch: u64) -> bool {
    match register {
        Some((at, supplies)) => at <= epoch && supplies,
        None => true,
    }
}

/// Whether a fork root is on the checkpoint that its basis names: the parent's own, and capped where that one ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (checkpoint_of == parent && cap == through && cap == at),
))]
pub(super) fn forks_at(parent: u128, at: u64, checkpoint_of: u128, through: u64, cap: u64) -> bool {
    checkpoint_of == parent && cap == through && cap == at
}

/// Whether the birth object of a database needs a copy from its head, which holds the birth root itself. `opens` says it of a
/// stored object, and is `None` where none is stored: that one left, and a copy would bring it back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (head_holds_birth && opens == Some(false))))]
pub(super) fn needs_copy(head_holds_birth: bool, opens: Option<bool>) -> bool {
    match opens { Some(opens) => head_holds_birth && !opens, None => false }
}

/// The files that a birth root names.
#[derive(Clone, Copy)]
pub(super) enum Files {
    None,
    /// A fork's: `owner` owns the catalog. A `shared` one was only capped, so it names the pages of the parent's root.
    Fork { owner: u128, shared: bool },
    Imported { owner: u128 },
}

/// Whose files a child reads until it publishes a root of its own.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Borrows {
    Nothing,
    /// The catalog that the root names belongs to another database.
    Catalog,
    /// The catalog is the child's, and the pages in it are those of the parent's root.
    ParentRoot,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Some file that the birth names belongs to another database.
pub(super) open spec fn reads_another(files: Files, child: u128) -> bool {
    match files {
        Files::None => false,
        Files::Fork { owner, shared, .. } => owner != child || shared,
        Files::Imported { owner } => owner != child,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Nothing <==> !reads_another(files, child),
    out is ParentRoot <==> (files matches Files::Fork { owner, shared, .. } && owner == child && shared),
))]
pub(super) fn borrows(files: Files, child: u128) -> Borrows {
    match files {
        Files::None => Borrows::Nothing,
        Files::Fork { owner, shared, .. } => {
            if owner != child { Borrows::Catalog } else if shared { Borrows::ParentRoot } else { Borrows::Nothing }
        }
        Files::Imported { owner } => if owner != child { Borrows::Catalog } else { Borrows::Nothing },
    }
}

/// Whether the reference of a birth keeps the root that it reads. A birth that reads no other database's needs none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (reads is None || held == reads)))]
pub(super) fn is_kept(reads: Option<Identity>, held: Option<Identity>) -> bool {
    match reads {
        Some(root) => match held { Some(held) => same_root(held, root), None => false },
        None => true,
    }
}

/// Whether a loss successor takes over the birth of `lost` itself. Otherwise it forks a root that its parent published.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (lost is Some && lost->0 != parent)))]
pub(super) fn inherits_birth(parent: u128, lost: Option<u128>) -> bool {
    match lost { Some(lost) => lost != parent, None => false }
}

/// Whether the birth of a lost database can be handed on: it was not disposed, its birth record stands, and it published no
/// root of its own, whose rows the birth would not have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!disposed && recorded && !published)))]
pub(super) fn hands_on(disposed: bool, recorded: bool, published: bool) -> bool { !disposed && recorded && !published }

/// Whether a successor's custody dependency is not below the one that it inherits. No reader of the successor would learn of
/// a higher one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (inherited is Some ==> successor is Some && inherited->0 <= successor->0),
))]
pub(super) fn carries(inherited: Option<u64>, successor: Option<u64>) -> bool {
    match inherited {
        Some(owed) => match successor { Some(held) => owed <= held, None => false },
        None => true,
    }
}

/// The floor that a fork cut lies below: the higher one of its root's and the parent's. None admits the cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> root <= cut && parent <= cut,
    out is Some ==> cut < out->0 && root <= out->0 && parent <= out->0 && (out->0 == root || out->0 == parent),
))]
pub(super) fn floor_above(cut: u64, root: u64, parent: u64) -> Option<u64> {
    let floor = if root < parent { parent } else { root };
    if cut < floor { Some(floor) } else { None }
}

/// The path from a loss successor back through the manifests that admitted the births on it.
pub(super) struct LossPath {
    /// The nearest and the farthest lost database between the successor and the parent, if any.
    pub(super) first: Option<u128>,
    pub(super) last: Option<u128>,
    pub(super) parent: u128,
    /// The last birth of the path is a declared loss.
    pub(super) ends_in_loss: bool,
    /// It is the birth that the fork root states.
    pub(super) ends_as_stated: bool,
    /// The successor reads at an exact cut of the parent.
    pub(super) exact: bool,
    /// Whether the path has the time of the filtered catalog, where there is one.
    pub(super) filtered: Option<bool>,
    pub(super) catalog_owner: u128,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LossPath {
    /// Whether the path admits the birth of a successor of `lost`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == {
            &&& lost == match self.first { Some(first) => first, None => self.parent }
            &&& self.first is None ==> self.ends_in_loss
            &&& self.exact ==> self.ends_as_stated
            &&& self.filtered is Some ==> self.filtered->0
            &&& self.catalog_owner != self.parent ==> self.last == Some(self.catalog_owner)
        },
    ))]
    pub(super) fn admits(&self, lost: u128) -> bool {
        let nearest = match self.first {
            Some(first) => first == lost,
            None => self.parent == lost && self.ends_in_loss,
        };
        let timed = match self.filtered { Some(agrees) => agrees, None => true };
        let owned = self.catalog_owner == self.parent || match self.last { Some(last) => last == self.catalog_owner, None => false };
        nearest && (!self.exact || self.ends_as_stated) && timed && owned
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each debt comes after the one before it, by issuer and then by position, and each has an issuer.
pub(super) open spec fn in_order(owed: Seq<(u128, u64)>) -> bool {
    &&& forall|i: int| 0 <= i < owed.len() ==> (#[trigger] owed[i]).0 != 0
    &&& forall|i: int, j: int| 0 <= i < j < owed.len() ==> before(#[trigger] owed[i], #[trigger] owed[j])
}

pub(super) open spec fn before(left: (u128, u64), right: (u128, u64)) -> bool {
    left.0 < right.0 || (left.0 == right.0 && left.1 < right.1)
}

}

/// Whether a list of owed erases is the one spelling of its debts: strictly ordered by issuer and position, with no erase
/// that names no issuer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == in_order(owed@)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the sums in range.")]
pub(super) fn ordered(owed: &[(u128, u64)]) -> bool {
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= owed@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] owed@[i]).0 != 0,
            forall|i: int, j: int| 0 <= i < j < at ==> before(#[trigger] owed@[i], #[trigger] owed@[j]),
        decreases owed@.len() - at,
    ))]
    while at < owed.len() {
        let next = owed[at];
        if next.0 == 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(owed@[at as int].0 == 0); }
            return false;
        }
        if at > 0 {
            let last = owed[at - 1];
            if !(last.0 < next.0 || (last.0 == next.0 && last.1 < next.1)) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(!before(owed@[at - 1], owed@[at as int])); }
                return false;
            }
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|i: int| 0 <= i < at implies before(#[trigger] owed@[i], owed@[at as int]) by {
                    if i < at - 1 { assert(before(owed@[i], owed@[at - 1])); }
                }
            }
        }
        at += 1;
    }
    true
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_nonempty_selection_of_the_named_child_can_be_opened() {
        let image = Some((11, (7, "selection")));
        assert_eq!(staged_image(filtered_birth(3, 3, 11, image)), Some("selection"));
        assert_eq!(staged_image(filtered_birth(3, 4, 11, image)), None);
        assert_eq!(staged_image(filtered_birth(3, 3, 12, image)), None);
        assert_eq!(staged_image(filtered_birth(3, 3, 11, Some((11, (0, "lost"))))), None);
    }

    #[test]
    fn a_failed_key_lookup_neither_closes_a_selection_nor_completes_puncture() {
        assert_eq!(staged_opening::<_, u8>(Ok(Some(7))), Ok(true));
        assert_eq!(staged_opening::<u8, u8>(Ok(None)), Ok(false));
        assert_eq!(staged_opening::<u8, _>(Err((true, 8))), Ok(false));
        assert_eq!(staged_puncture(Err((true, 8))), Ok(()));
        assert_eq!(staged_opening::<u8, _>(Err((false, 9))), Err(9));
        assert_eq!(staged_puncture(Err((false, 9))), Err(9));
    }

    #[test]
    fn an_unread_object_is_never_told_as_gone() {
        for gone_since in [false, true] {
            assert!(matches!(listed::<(), _>(Read::Failed(1), gone_since), Listed::Unread(1)));
            assert!(matches!(listed::<(), u8>(Read::Closed, gone_since), Listed::Gone(None)));
            assert!(matches!(listed::<_, u8>(Read::Bytes(7), gone_since), Listed::Open(7)));
        }
        assert!(matches!(listed::<(), _>(Read::Missing(2), true), Listed::Gone(Some(2))));
        assert!(matches!(listed::<(), _>(Read::Missing(2), false), Listed::Unread(2)));
    }

    #[test]
    fn a_checkpoint_of_other_bytes_or_another_position_is_foreign() {
        assert_eq!(beside(Some((4, true)), 4), Beside::Own);
        assert_eq!((beside(Some((4, false)), 4), beside(Some((5, true)), 4)), (Beside::Foreign, Beside::Foreign));
        assert_eq!(beside(None, 4), Beside::Absent);
    }

    #[test]
    fn owed_erases_have_one_order() {
        assert!(ordered(&[]) && ordered(&[(1, 5), (1, 6), (2, 0)]));
        assert!(!ordered(&[(1, 5), (1, 5)]) && !ordered(&[(2, 0), (1, 6)]) && !ordered(&[(0, 1)]));
    }

    #[test]
    fn a_fork_cut_reaches_the_higher_floor() {
        assert_eq!((floor_above(5, 5, 3), floor_above(5, 6, 3), floor_above(5, 3, 7)), (None, Some(6), Some(7)));
    }
}
