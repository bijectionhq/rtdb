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

/// A checkpoint for the fenced segment must agree with its base, roster and log before its seal can count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> checkpoint_base == fenced_base && same_members && same_log,
))]
pub(super) fn covering_header_step(checkpoint_base: u64, fenced_base: u64, same_members: bool, same_log: bool) -> bool {
    checkpoint_base == fenced_base && same_members && same_log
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

/// Whether the walk also takes the segments below a covering root, which only a writer gives up.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (mode is WriterRecovery)))]
pub(super) fn sweeps_covered(mode: WalkMode) -> bool {
    match mode {
        WalkMode::WriterRecovery => true,
        WalkMode::ReadOnly | WalkMode::Recorded => false,
    }
}

/// Whether the segment that ends at `end` is above everything that was given up. The log gives up a prefix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (end > given_up)))]
pub(super) fn is_kept(end: u64, given_up: u64) -> bool { end > given_up }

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

/// Whether an image stands for the birth of a log, which is at position 0. `digest` says that it is the root that the head took
/// for the birth, and `birth` that the image cuts no record of this log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> through == 0,
        out matches Some(same) ==> same == (digest && birth),
))]
pub(super) fn birth_named(through: u64, digest: bool, birth: bool) -> Option<bool> {
    if through == 0 { Some(digest && birth) } else { None }
}

/// Whether the image at a parked checkpoint's position is that checkpoint's root. `reference` compares the two cuts,
/// and is none where the image has no checkpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (root && reference == Some(true))))]
pub(super) fn checkpoint_named(root: bool, reference: Option<bool>) -> bool {
    match reference {
        Some(same) => root && same,
        None => false,
    }
}

/// Only a sealed checkpoint yields a verification result.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> verified == Some(true)))]
pub(super) fn wake_evidence(verified: Option<bool>) -> bool {
    matches!(verified, Some(true))
}
