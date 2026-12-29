//! What one changed row does to its leaf of the census, which pages a new root keeps, and which stored pages it admits.
//!
//! `verification/verus/w16_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a change of one row does to the leaf that it belongs to.
#[derive(Clone, Copy)]
pub(super) enum LeafEdit {
    Replace,
    Remove,
    Insert,
    /// The leaf does not hold the row that the change takes away.
    Lost,
}

/// How a census goes on to its next rows.
#[derive(Clone, Copy)]
pub(super) enum Revision {
    /// Neither has rows.
    Empty,
    /// No page stands yet, so all rows are packed.
    Pack,
    /// Only the pages of changed rows are written again.
    Edit,
}

/// What a page is under another name.
#[derive(Clone, Copy)]
pub(super) enum Renaming {
    Keep,
    /// The same bytes take a new name.
    Rename,
    /// The bytes name the children, so they follow theirs.
    Descend,
}

/// What a change that leaves the row (`kept`) or takes it away does to a leaf that holds it (`found`) or not.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Lost <==> !found && !kept,
        out is Remove <==> found && !kept,
        out is Insert <==> !found && kept,
        out is Replace <==> found && kept,
))]
pub(super) fn leaf_edit(found: bool, kept: bool) -> LeafEdit {
    match (found, kept) {
        (true, true) => LeafEdit::Replace,
        (true, false) => LeafEdit::Remove,
        (false, true) => LeafEdit::Insert,
        (false, false) => LeafEdit::Lost,
    }
}

/// Whether a page stays after an edit. An empty page is dropped from its parent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> entries == 0))]
pub(super) fn keeps_page(entries: usize) -> bool { entries > 0 }

/// How a census whose tree `stands` or not goes on to `rows` rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stands ==> out is Edit,
        !stands ==> (out is Empty <==> rows == 0),
        !stands ==> !(out is Edit),
))]
pub(super) fn revision(stands: bool, rows: usize) -> Revision {
    if stands { Revision::Edit } else if rows == 0 { Revision::Empty } else { Revision::Pack }
}

/// The bytes read so far, with those of one more page. It stays at the largest number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if weight + bytes <= usize::MAX { weight + bytes } else { usize::MAX as int },
))]
pub(super) fn weighed(weight: usize, bytes: usize) -> usize {
    if bytes <= usize::MAX - weight { weight + bytes } else { usize::MAX }
}

/// What a page becomes in the object space of another database. Only a leaf that the database owns can stay unread.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Descend <==> !leaf,
        out is Keep <==> leaf && owned,
))]
pub(super) fn localizing(owned: bool, leaf: bool) -> Renaming {
    if !leaf { Renaming::Descend } else if owned { Renaming::Keep } else { Renaming::Rename }
}

/// Whether a branch stays: the database owns it, and each child stayed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !owned || !same_children))]
pub(super) fn keeps_branch(owned: bool, same_children: bool) -> bool { owned && same_children }

/// What a page becomes when fresh names shift. Below a page that is not fresh, none is.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Keep <==> !fresh,
        out is Rename <==> fresh && leaf,
))]
pub(super) fn shifting(fresh: bool, leaf: bool) -> Renaming {
    if !fresh { Renaming::Keep } else if leaf { Renaming::Rename } else { Renaming::Descend }
}

/// Whether a child was added: the branch before did not hold its key, or there was no branch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held is None ==> out,
        held is Some ==> out == !(held->0),
))]
pub(super) fn is_new_child(held: Option<bool>) -> bool {
    match held { Some(held) => !held, None => true }
}

/// Whether a snapshot is in the format that this version writes. An older one is not read either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> format < written || format > written))]
pub(super) fn knows_format(format: u32, written: u32) -> bool { format == written }

/// Whether a stored page is admitted: its number of entries is one that a page of its kind has, and their keys ascend.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !bounded || !ascending))]
pub(super) fn admits_page(bounded: bool, ascending: bool) -> bool { bounded && ascending }

/// Whether a stored row is admitted: it belongs under the path of its leaf, and no other leaf `held` it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> under, under ==> out == !held))]
pub(super) fn admits_row(under: bool, held: bool) -> bool { under && !held }
