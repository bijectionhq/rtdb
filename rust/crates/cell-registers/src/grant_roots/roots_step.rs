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

/// A concurrent publication settles a policy write only for the requested digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (configured == Some(digest))))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.policyCurrent
pub(super) fn policy_current(configured: Option<[u8; 32]>, digest: [u8; 32]) -> bool {
    configured == Some(digest)
}

/// Repeat a failed revocation write only over a different snapshot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (observed != attempted)))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.retryRevocations
pub(super) fn retry_revocations(attempted: u64, observed: u64) -> bool {
    observed != attempted
}

/// Retry on the winning snapshot, preserving the original failure if the version did not change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if observed == attempted { Err(error) } else { Ok(winner) },
))]
pub(super) fn revocation_retry_step<T, E>(attempted: u64, observed: u64, winner: T, error: E) -> Result<T, E> {
    if retry_revocations(attempted, observed) { Ok(winner) } else { Err(error) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn retry_uses_the_winning_snapshot_or_returns_the_publish_error() {
    assert_eq!(revocation_retry_step(4, 5, "new", "failed"), Ok("new"));
    assert_eq!(revocation_retry_step(4, 4, "same", "failed"), Err("failed"));
}

/// Custody must return the entire staged slot at the requested activation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_slot && opened == requested)))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.reopenedSigner
pub(super) fn reopened_signer(same_slot: bool, opened: u64, requested: u64) -> bool {
    same_slot && opened == requested
}

/// The first activation has no prior key to exclude.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match prior_matches {
    None => true,
    Some(same_key) => !same_key,
}))]
// lean-link: control_words = RTDB.Cell.PrincipalRevocations.freshSigner
pub(super) fn fresh_signer(prior_matches: Option<bool>) -> bool {
    !matches!(prior_matches, Some(true))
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
