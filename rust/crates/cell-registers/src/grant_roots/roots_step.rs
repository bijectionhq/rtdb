//! When a cell has published grant roots.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a version of the stream is a published set. Version zero is the empty predecessor that opens the epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (1 <= version)))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.publishedRoots
pub(super) fn is_published(version: u64) -> bool {
    version != 0
}

/// A later revision can be empty again after the last removal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (incarnation > 0 && valid && (version == 0 ==> count == 0)),
))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.admittedSnapshot
pub(super) fn admits_snapshot(incarnation: u128, valid: bool, version: u64, count: usize) -> bool {
    incarnation != 0 && valid && (is_published(version) || count == 0)
}

/// A lost create race only succeeds for the very same stream.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (held == Some(requested))))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.installedEpoch
pub(super) fn installed_epoch(held: Option<u128>, requested: u128) -> bool {
    match held {
        None => false,
        Some(found) => found == requested,
    }
}

pub(super) enum Activation {
    /// The one that is installed already.
    Installed,
    /// The next one.
    Next,
    Refused,
}

/// What activation `asked` is after the one `installed`. The first is version 1, and none is left out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Installed <==> installed == Some(asked),
        out is Next <==> match installed { Some(version) => asked as int == version + 1, None => asked == 1 },
))]
pub(super) fn activation(installed: Option<u64>, asked: u64) -> Activation {
    match installed {
        Some(version) => if version == asked {
            Activation::Installed
        } else if version.checked_add(1) == Some(asked) {
            Activation::Next
        } else {
            Activation::Refused
        },
        None => if asked == 1 { Activation::Next } else { Activation::Refused },
    }
}
