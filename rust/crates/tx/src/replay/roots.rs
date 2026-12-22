#![allow(unexpected_cfgs)]

//! Which roots a replay holds, and which publication a prefix shows it applied.
//!
//! A root is its `through` and its digest together ([`names`]): an equal image published at a later `through` is another
//! root. A replay holds at most two roots, the newest and the one before it ([`rotate`]). A publication that names the
//! newest root again replaces it and keeps the older one; any other publication demotes the newest to older. So the two
//! held roots never name one root, and the newest is always the last publication applied. A trim to `floor` forgets the
//! older root once it was applied below the floor ([`keeps_older`]). A publication is journalled in a prefix exactly when
//! a held root applied it at a position above its `through` and at or below the prefix head ([`journals`]).
//!
//! Reclamation keeps the objects of the roots a replay holds: `durable_roots::object_keys_at` lists the root objects at
//! one `through`, and the top page of each is `catalog::root_name(database, through)`, so the placement a release names
//! is a function of the database and the cut alone (Lean `HistoryReclamation.rootPlacement`).

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Two publications name one root.
pub open spec fn same_root(through: u64, root: [u8; 32], other_through: u64, other_root: [u8; 32]) -> bool {
    through == other_through && root@ == other_root@
}

/// The held pair after `newest` is applied. `renames` says whether `newest` names the current newest root.
pub open spec fn rotated<R>(held: Option<(Option<R>, R)>, newest: R, renames: bool) -> (Option<R>, R) {
    match held {
        None => (None, newest),
        Some((older, current)) => (if renames { older } else { Some(current) }, newest),
    }
}

/// The held pair names two roots at most once each.
pub open spec fn distinct<R>(held: Option<(Option<R>, R)>, name: spec_fn(R) -> (u64, Seq<u8>)) -> bool {
    match held {
        Some((Some(older), newest)) => name(older) != name(newest),
        _ => true,
    }
}

} // verus!

/// Whether a publication at `(through, root)` names the held root at `(held_through, held_root)`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == same_root(held_through, *held_root, through, *root),
))]
pub(crate) fn names(held_through: u64, held_root: &[u8; 32], through: u64, root: &[u8; 32]) -> bool {
    if held_through != through {
        return false;
    }
    let equal = *held_root == *root;
    #[cfg(verus_keep_ghost)]
    proof! {
        if equal { assert(held_root@ =~= root@); }
    }
    equal
}

/// The held pair once `newest` is applied: a re-named newest root is replaced and keeps the older one, any other is
/// demoted to older.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rotated(held, newest, renames),
))]
pub(crate) fn rotate<R>(held: Option<(Option<R>, R)>, newest: R, renames: bool) -> (Option<R>, R) {
    match held {
        None => (None, newest),
        Some((older, current)) => (if renames { older } else { Some(current) }, newest),
    }
}

/// Whether the older root survives a trim to `floor`: only one applied at or above the floor does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (floor <= applied_at),
))]
pub(crate) fn keeps_older(applied_at: u64, floor: u64) -> bool {
    floor <= applied_at
}

/// Whether a held root applied at `applied_at` journals the publication of `through` in a prefix ending at `head`.
/// `same` says whether the root's publication is that one. The publication installed at the opening cut has no record
/// above its `through`, so it never counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through < applied_at && applied_at <= head && same),
))]
pub(crate) fn journals(applied_at: u64, through: u64, head: u64, same: bool) -> bool {
    through < applied_at && applied_at <= head && same
}
