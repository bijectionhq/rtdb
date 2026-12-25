//! Whom a position of an inherited history is named after.
//!
//! The head lists the ancestors of its own cell. A regional replacement took its history from a database of another cell,
//! which stands behind that list and which only a birth record names. A position that reaches past the whole list may be
//! that database's, so it is named only after the record was looked for, and is told as unknown where the record is gone.
//! `verification/verus/holder_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What stands behind the listed ancestors.
#[derive(Clone, Copy)]
pub enum Behind {
    /// Nobody: the last one began its own history, or the database itself did.
    Nobody,
    /// The database of a lost region, whose history was taken in through this position.
    Source { through: u64 },
    /// Somebody, but the record that names it is gone.
    Unknown,
}

#[derive(Clone, Copy)]
pub enum Named {
    /// The database itself.
    Own,
    /// The listed ancestor with this number, the nearest one first.
    Listed(usize),
    /// The database behind the list.
    Source,
    /// One of those the database was born of, and nobody can say which.
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {
    /// The position passes every listed ancestor. `found` is the most distant one that it reaches.
    pub open spec fn passes_all(found: Option<usize>, listed: usize) -> bool {
        match found { Some(at) => at + 1 == listed, None => listed == 0 }
    }
}

/// Whether what stands behind the list has to be looked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == passes_all(found, listed)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves the difference in range.")]
pub fn looks_behind(found: Option<usize>, listed: usize) -> bool {
    match found {
        Some(at) => at < listed && listed - at == 1,
        None => listed == 0,
    }
}

/// Who held `position`. `behind` counts only where the position passes the whole list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> passes_all(found, listed) && behind is Unknown,
        out is Source <==> passes_all(found, listed) && (behind matches Behind::Source { through } && position <= through),
        out matches Named::Listed(at) ==> found == Some(at),
        out is Own ==> found is None,
))]
pub fn names(found: Option<usize>, listed: usize, behind: Behind, position: u64) -> Named {
    if looks_behind(found, listed) {
        match behind {
            Behind::Unknown => return Named::Unknown,
            Behind::Source { through } => if position <= through { return Named::Source; },
            Behind::Nobody => {}
        }
    }
    match found {
        Some(at) => Named::Listed(at),
        None => Named::Own,
    }
}
