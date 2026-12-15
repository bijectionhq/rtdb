#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn allows(
        same_pool: bool, signed_pool: bool, exact_birth: bool, covered: bool, granted: u16, required: u16,
    ) -> bool {
        same_pool && signed_pool && exact_birth && covered && required != 0 && granted & required == required
    }

    pub open spec fn covers(
        same_use: bool, accepted: (u64, u64), observed: (u64, u64),
    ) -> bool {
        same_use && accepted.0 <= observed.0 && accepted.1 <= observed.1
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == allows(same_pool, signed_pool, exact_birth, covered, granted, required),
))]
pub(crate) fn authorize(
    same_pool: bool, signed_pool: bool, exact_birth: bool, covered: bool, granted: u16, required: u16,
) -> bool {
    same_pool && signed_pool && exact_birth && covered && required != 0 && granted & required == required
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == covers(same_use, accepted, observed),
))]
pub(crate) fn advance(same_use: bool, accepted: (u64, u64), observed: (u64, u64)) -> bool {
    same_use && observed.0 >= accepted.0 && observed.1 >= accepted.1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (current == issued && now < expires_at),
))]
pub(crate) fn root_live(current: u64, issued: u64, now: i64, expires_at: i64) -> bool {
    current == issued && expires_at > now
}

/// The decision on one source event of a firing under one authority observation.
/// `Anomalous` is permanent and fails the firing; `Lagging` is a transient wait; `Revoked` is definite.
// Verus compares the decision with spec equality; only the compiled crate derives the comparison and display traits.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub(crate) enum ReactionDecision {
    Anomalous,
    Lagging,
    Revoked,
    Admitted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !exact_event || !realm_matches || !same_authority {
        ReactionDecision::Anomalous
    } else if accepted < admitted {
        ReactionDecision::Lagging
    } else if actor_revoked || grant_revoked || grant_withdrawn {
        ReactionDecision::Revoked
    } else {
        ReactionDecision::Admitted
    },
))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn reaction_decision(
    exact_event: bool, realm_matches: bool, same_authority: bool, admitted: u64, accepted: u64,
    actor_revoked: bool, grant_revoked: bool, grant_withdrawn: bool,
) -> ReactionDecision {
    let lagging = accepted < admitted;
    let withdrawn = actor_revoked || grant_revoked || grant_withdrawn;
    if !exact_event || !realm_matches || !same_authority {
        ReactionDecision::Anomalous
    } else if lagging {
        ReactionDecision::Lagging
    } else if withdrawn {
        ReactionDecision::Revoked
    } else {
        ReactionDecision::Admitted
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (writes && exact_actor && recorded == observed),
))]
pub(crate) fn write_admission(writes: bool, exact_actor: bool, recorded: u64, observed: u64) -> bool {
    writes && exact_actor && recorded == observed
}
