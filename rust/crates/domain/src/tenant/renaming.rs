//! Which members of a lost Cell's audience its replacement admits.
//!
//! A selector that a Cell names admits only at that Cell, and an OIDC subject admits at every Cell. A regional
//! replacement moves the lost Cell's assigned keys to its own name. A selector that already names the replacement Cell
//! admitted no one at the lost Cell, so the replacement drops it. Kept, it would admit a member the lost Cell refused, and
//! a moved key could meet it and take its rights.
//!
//! Verus area `audience_renaming` checks the decision. `the_same_members_are_admitted` states what a replacement
//! relies on, and `RTDB.Cell.FixedAudience.replacement_admits` states it for a whole audience.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub enum Kind {
    /// An assigned key, which moves with the history.
    Key,
    /// A local account, which belongs to its Cell's own accounts and never moves.
    Account,
    /// An OIDC subject, which names no Cell.
    Issued,
}

/// The Cell a selector names. A Cell that replaces itself is the `Lost` one.
#[derive(Clone, Copy)]
pub enum Names {
    Lost,
    Replacement,
    Other,
}

#[derive(Clone, Copy)]
pub enum Renaming {
    /// The selector names the replacement Cell from now on.
    Moves,
    Stays,
    Drops,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Whether the lost Cell admitted a member through the selector.
pub open spec fn admitted(kind: Kind, names: Names) -> bool { kind is Issued || names is Lost }

/// Whether the replacement Cell admits a member through what becomes of the selector.
pub open spec fn admits(kind: Kind, names: Names, renaming: Renaming) -> bool {
    match renaming {
        Renaming::Moves => true,
        Renaming::Stays => kind is Issued || names is Replacement,
        Renaming::Drops => false,
    }
}

/// The replacement admits a member exactly when the lost Cell did, except a local account of the lost Cell, which it
/// never admits. A selector that names the replacement Cell afterwards was moved there, so no two of them are one.
pub proof fn the_same_members_are_admitted(kind: Kind, names: Names, renaming: Renaming)
    requires renaming == renamed(kind, names),
    ensures
        admits(kind, names, renaming) <==> admitted(kind, names) && !(kind is Account),
        !(kind is Issued) && names is Replacement ==> renaming is Drops,
{}

pub open spec fn renamed(kind: Kind, names: Names) -> Renaming {
    match (kind, names) {
        (Kind::Issued, _) => Renaming::Stays,
        (_, Names::Replacement) => Renaming::Drops,
        (Kind::Key, Names::Lost) => Renaming::Moves,
        _ => Renaming::Stays,
    }
}

}

/// What becomes of a selector of the lost Cell's audience.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == renamed(kind, names),
        admits(kind, names, out) <==> admitted(kind, names) && !(kind is Account),
))]
pub const fn rename(kind: Kind, names: Names) -> Renaming {
    match (kind, names) {
        (Kind::Issued, _) => Renaming::Stays,
        (Kind::Key | Kind::Account, Names::Replacement) => Renaming::Drops,
        (Kind::Key, Names::Lost) => Renaming::Moves,
        (Kind::Key, Names::Other) | (Kind::Account, Names::Lost | Names::Other) => Renaming::Stays,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if lost { Names::Lost } else if replacement { Names::Replacement } else { Names::Other }),
))]
pub(crate) fn named_cell(lost: bool, replacement: bool) -> Names {
    if lost { Names::Lost } else if replacement { Names::Replacement } else { Names::Other }
}
