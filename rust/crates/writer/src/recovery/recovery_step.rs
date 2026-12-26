//! What a recovery walk accepts: which look a seal may rest on, which root a genesis names, and which refusals stay.
//!
//! `verification/verus/w14_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Who walks, and so what the walk may write and how far it opens.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WalkMode {
    WriterRecovery,
    ReadOnly,
    Recorded,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A root through `through` holds every record up to `end`.
pub open spec fn holds(through: u64, end: u64) -> bool { end <= through }

/// The last position that a look counts on, over the end of the segments below.
pub open spec fn looked(last: Option<u64>, below: u64) -> u64 {
    match last {
        Some(at) => if at > below { at } else { below },
        None => below,
    }
}

/// A root image is the one that a genesis names, where all that the genesis states of it agrees.
pub open spec fn identical(digest: bool, chain: bool, basis: bool) -> bool { digest && chain && basis }

}

/// Whether a look at the head of version `look` is one at the head that a seal replaces.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (look == head)))]
pub(super) fn same_version(look: u64, head: u64) -> bool { look == head }

/// Whether a writer capability and the head that a seal answered are of one act on this log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (installed && database && pool && consistent && hot),
))]
pub(super) fn capability_admitted(installed: bool, database: bool, pool: bool, consistent: bool, hot: bool) -> bool {
    if !installed || !database || !pool {
        return false;
    }
    consistent && hot
}

/// Whether a root through `through` covers the records below a segment, the last of which is at `below`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == holds(through, below)))]
pub(super) fn covers(through: u64, below: u64) -> bool { through >= below }

/// How far the look of a seat reaches: to the last record that a quorum held, and never short of the segments below.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == looked(last, below),
        out >= below,
        last matches Some(at) ==> out >= at,
))]
pub(super) fn look_through(last: Option<u64>, below: u64) -> u64 {
    match last {
        Some(at) => if at < below { below } else { at },
        None => below,
    }
}

/// Whether a refused walk says no more than that nothing stands in for the damaged root. `same` says that it is the refusal
/// of the damaged root itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same || no_root || no_genesis)))]
pub(super) fn nothing_stands_in(same: bool, no_root: bool, no_genesis: bool) -> bool {
    same || no_root || no_genesis
}

/// Whether the walk also settles the segments below a covering root. A reader writes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (mode is WriterRecovery)))]
pub(super) fn sweeps_covered(mode: WalkMode) -> bool {
    match mode {
        WalkMode::WriterRecovery => true,
        WalkMode::ReadOnly | WalkMode::Recorded => false,
    }
}

/// Whether the listed root, of which `known` says if it is the one that the genesis names, is known to be another.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (known == Some(false))))]
pub(super) fn known_other(known: Option<bool>) -> bool {
    match known {
        Some(same) => !same,
        None => false,
    }
}

/// Whether the object of a parked root that is absent means that the walk has no root, and not that a listed one is damaged.
/// The register reaches the end of the predecessor where `listed` does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (absent && !(listed matches Some(through) && holds(through, end))),
))]
pub(super) fn parked_root_missing(listed: Option<u64>, end: u64, absent: bool) -> bool {
    let short = match listed {
        Some(through) => through < end,
        None => true,
    };
    short && absent
}

/// Whether an unbounded walk met a root that a later segment published after the head was read. `owner` says of the
/// checkpoint whether the walked segment owns it, and where it ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!bounded && (owner matches Some(cut) && !cut.0 && cut.1 == through)),
))]
pub(super) fn overtaken(bounded: bool, owner: Option<(bool, u64)>, through: u64) -> bool {
    match owner {
        Some((own, at)) => !bounded && !own && at == through,
        None => false,
    }
}

/// Whether a genesis and an image speak of the same position, so that the genesis can name the image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (named == through)))]
pub(super) fn names_position(named: u64, through: u64) -> bool { named == through }

/// Whether an image stands for an empty birth. Such a birth has no digest, so only the empty basis does.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> through == 0,
        out matches Some(same) ==> same == empty,
))]
pub(super) fn empty_named(through: u64, empty: bool) -> Option<bool> {
    if through == 0 { Some(empty) } else { None }
}

/// Whether the image at a birth root's position is that root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == identical(digest, chain, basis)))]
pub(super) fn root_named(digest: bool, chain: bool, basis: bool) -> bool {
    digest && chain && basis
}

/// Whether the image at a parked checkpoint's position is that checkpoint's root. `reference` compares the two references,
/// and is none where the image has no checkpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (root && reference == Some(true))))]
pub(super) fn checkpoint_named(root: bool, reference: Option<bool>) -> bool {
    match reference {
        Some(same) => root && same,
        None => false,
    }
}
