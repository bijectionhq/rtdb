#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `next` is the version right after `held`. An editor names the version that its edit will have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (next as int == held + 1)))]
pub(crate) fn follows(held: u64, next: u64) -> bool { held < u64::MAX && next == held + 1 }
/// What an activation of the pool's signing key at some version is.
#[derive(Clone, Copy)]
pub(crate) enum Activation {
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
pub(crate) fn activation(installed: Option<u64>, asked: u64) -> Activation {
    match installed {
        Some(version) => if version == asked {
            Activation::Installed
        } else if follows(version, asked) {
            Activation::Next
        } else {
            Activation::Refused
        },
        None => if asked == 1 { Activation::Next } else { Activation::Refused },
    }
}

/// Whether a key becomes the pool's signer: the next activation, well formed, and another key than the one that it ends.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (well_formed && !same_key
        && match installed { Some(version) => asked as int == version + 1, None => asked == 1 }),
))]
pub(super) fn may_sign_next(installed: Option<u64>, asked: u64, well_formed: bool, same_key: bool) -> bool {
    match activation(installed, asked) {
        Activation::Next => well_formed && !same_key,
        Activation::Installed | Activation::Refused => false,
    }
}

/// Whether a set at version `set` may hold a policy that it recorded at `version`. A digest of zeros names no policy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (names_a_policy && 0 < version <= set)))]
pub(super) fn policy_stands(names_a_policy: bool, version: u64, set: u64) -> bool {
    names_a_policy && version > 0 && version <= set
}

/// Whether a new configured policy digest may be recorded: nonzero digest and not already current.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (names_a_policy && !already_current)))]
pub(super) fn may_record_policy(names_a_policy: bool, already_current: bool) -> bool {
    names_a_policy && !already_current
}

/// Whether genesis registration may proceed: only when no root set version has been published yet.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (version == 0)))]
pub(crate) fn genesis_needed(version: u64) -> bool {
    version == 0
}

/// Whether a staged signer key reopened from custody matches itself and the requested activation version.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_slot && opened_version == requested_version),
))]
pub(crate) fn signer_custody_matches(same_slot: bool, opened_version: u64, requested_version: u64) -> bool {
    same_slot && opened_version == requested_version
}
