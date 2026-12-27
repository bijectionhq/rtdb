//! What an applied publication does to its table, and what an edited leaf leaves of the name of a file.
//!
//! `verification/verus/w34_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an applied record changes.
pub(super) enum Course {
    /// The derived files of live tries.
    Derived,
    /// Nothing: a cold manifest's successor takes and adds no live file.
    Unchanged,
    /// The live files.
    Files,
}

/// How the name of a file stands after an edit of its leaf.
pub(super) enum Edited {
    /// The leaf still holds the lifetime of the file.
    Named,
    /// The lifetime is gone, and other files keep the leaf.
    Forgotten,
    /// The lifetime is gone, and the leaf holds nothing any more.
    Emptied,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn edited(named: bool, empty: bool) -> Edited {
    if named {
        Edited::Named
    } else if empty {
        Edited::Emptied
    } else {
        Edited::Forgotten
    }
}

/// `same` says of a name that is indexed whether it stands in the partition of the file that is admitted.
pub(super) open spec fn moves(same: Option<bool>) -> bool {
    same == Some(false)
}

}

/// What an applied record does. A derived one takes no live file, also where it names a cold successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Derived <==> derived,
    out is Unchanged <==> !derived && successor,
    out is Files <==> !derived && !successor,
))]
pub(super) fn course(derived: bool, successor: bool) -> Course {
    if derived {
        Course::Derived
    } else if successor {
        Course::Unchanged
    } else {
        Course::Files
    }
}

/// Whether a file that is admitted leaves the partition that its name was indexed under.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == moves(same)))]
pub(super) fn changes_partition(same: Option<bool>) -> bool {
    match same {
        Some(stays) => !stays,
        None => false,
    }
}

/// What to do with the index of a name once its leaf was edited.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == edited(named, empty)))]
pub(super) fn after_edit(named: bool, empty: bool) -> Edited {
    if named {
        Edited::Named
    } else if empty {
        Edited::Emptied
    } else {
        Edited::Forgotten
    }
}
