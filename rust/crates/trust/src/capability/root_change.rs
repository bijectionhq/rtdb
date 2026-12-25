//! What may follow what stands: an edit of the cell's grant roots, a rotation of one of them, a pool signer's next key.
//!
//! A rotation is judged under the rule that stands, or under the one before where the same rotation is told again. So a
//! rule that was replaced signs no further change, and a root that stands can always be rotated. The Verus area
//! `root_change` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `next` is the version right after `held`. An editor names the version that its edit will have.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (next as int == held + 1)))]
pub(crate) fn follows(held: u64, next: u64) -> bool { held < u64::MAX && next == held + 1 }

/// An operator's edit of the root set, as far as it decides whether the edit may be made.
#[derive(Clone, Copy)]
pub(super) enum Edit {
    /// Whether the maximum scope is one that a root may have.
    Register { valid: bool },
    /// `wider`: the new scope contains the old one and is another.
    Widen { valid: bool, wider: bool },
    Remove,
}

/// Whether the edit may be made where a root of its name `stands` or none does. Nothing replaces a root that stands, and no
/// edit narrows one: that would leave chains that say more than their root.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> stands == !(edit is Register),
        edit matches Edit::Register { valid } ==> out == (!stands && valid),
        edit matches Edit::Widen { valid, wider } ==> out == (stands && valid && wider),
        edit is Remove ==> out == stands,
))]
pub(super) fn may_edit(stands: bool, edit: Edit) -> bool {
    match edit {
        Edit::Register { valid } => !stands && valid,
        Edit::Widen { valid, wider } => stands && valid && wider,
        Edit::Remove => stands,
    }
}

/// The version of a root that stands, and the one before it where a rotation made it.
#[derive(Clone, Copy)]
pub(super) struct Standing {
    pub(super) version: u64,
    pub(super) before: Option<u64>,
}

/// A rotation held against the root that stands.
#[derive(Clone, Copy)]
pub(super) struct Asked {
    pub(super) from: u64,
    pub(super) same_ceiling: bool,
    pub(super) same_rule: bool,
}

/// Which rule has to have signed a rotation.
#[derive(Clone, Copy)]
pub(super) enum Under {
    /// None: the root is at another version.
    Moved,
    /// None: it changes the maximum scope, or it changes no rule.
    Refused,
    /// The rule before: this very rotation has been made, and nothing is left to do.
    Before,
    /// The rule that stands: the rotation replaces it.
    Current,
}

/// Which rule has to have signed the rotation that is asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Current <==> asked.from == standing.version && asked.same_ceiling && !asked.same_rule,
        out is Before <==> standing.before == Some(asked.from) && asked.same_ceiling && asked.same_rule,
        out is Moved ==> asked.from != standing.version,
        out is Refused ==> asked.from == standing.version && (!asked.same_ceiling || asked.same_rule),
))]
pub(super) fn rotation_under(standing: Standing, asked: Asked) -> Under {
    let made = match standing.before {
        Some(before) => before == asked.from && asked.same_ceiling && asked.same_rule,
        None => false,
    };
    if made {
        Under::Before
    } else if asked.from != standing.version {
        Under::Moved
    } else if !asked.same_ceiling || asked.same_rule {
        Under::Refused
    } else {
        Under::Current
    }
}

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

/// Whether one root entry inside a root set is valid: stands at the set version, has a valid ceiling, and if it is
/// the assignment root it covers the whole cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (stands && ceiling_valid && (!is_assignment || cell_coverage)),
))]
pub(super) fn root_entry_valid(
    stands: bool, ceiling_valid: bool, is_assignment: bool, cell_coverage: bool,
) -> bool {
    stands && ceiling_valid && (!is_assignment || cell_coverage)
}

/// Whether a root set satisfies all structural invariants: ordered identified revocations, valid policy revision,
/// bounded root count, and every root entry valid.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (revocations_ordered && revocations_identified && policy_ok
        && root_count <= max_roots && all_roots_valid),
))]
pub(super) fn root_set_valid(
    revocations_ordered: bool, revocations_identified: bool, policy_ok: bool,
    root_count: usize, max_roots: usize, all_roots_valid: bool,
) -> bool {
    revocations_ordered && revocations_identified && policy_ok && root_count <= max_roots && all_roots_valid
}
