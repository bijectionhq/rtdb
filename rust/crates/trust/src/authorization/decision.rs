#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]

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

    /// Whether a fixed identifier carries at least one nonzero byte.
    pub open spec fn nonzero(bytes: Seq<u8>) -> bool {
        exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0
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

/// The decision on one recorded write under one authority observation.
/// `Anomalous` is permanent and fails the caller's use; `Lagging` is a transient wait; `Revoked` is definite.
// Verus compares the decision with spec equality; only the compiled crate derives the comparison and display traits.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum RecordedWriteDecision {
    Anomalous,
    Lagging,
    Revoked,
    Admitted,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if !exact_event || !realm_matches || !same_authority {
        RecordedWriteDecision::Anomalous
    } else if accepted < admitted {
        RecordedWriteDecision::Lagging
    } else if actor_revoked || grant_revoked || grant_withdrawn {
        RecordedWriteDecision::Revoked
    } else {
        RecordedWriteDecision::Admitted
    },
))]
#[allow(clippy::too_many_arguments)]
pub(crate) fn recorded_write_decision(
    exact_event: bool, realm_matches: bool, same_authority: bool, admitted: u64, accepted: u64,
    actor_revoked: bool, grant_revoked: bool, grant_withdrawn: bool,
) -> RecordedWriteDecision {
    let lagging = accepted < admitted;
    let withdrawn = actor_revoked || grant_revoked || grant_withdrawn;
    if !exact_event || !realm_matches || !same_authority {
        RecordedWriteDecision::Anomalous
    } else if lagging {
        RecordedWriteDecision::Lagging
    } else if withdrawn {
        RecordedWriteDecision::Revoked
    } else {
        RecordedWriteDecision::Admitted
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (writes && exact_actor && recorded == observed),
))]
pub(crate) fn write_admission(writes: bool, exact_actor: bool, recorded: u64, observed: u64) -> bool {
    writes && exact_actor && recorded == observed
}

/// Whether `bytes` contains at least one nonzero byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == nonzero(bytes@)))]
pub(crate) fn is_nonzero(bytes: &[u8]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes@.len(),
            forall|k: int| 0 <= k < i ==> #[trigger] bytes@[k] == 0,
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bytes@[i as int] != 0); }
            return true;
        }
        i += 1;
    }
    false
}

/// Whether a use of a recorded write carries a positive transaction id and nonzero consumer, attempt and effect ids.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (tx > 0 && nonzero(consumer@) && nonzero(attempt@) && nonzero(effect@)),
))]
pub(crate) fn valid_recorded_use(
    tx: i64, consumer: &[u8; 16], attempt: &[u8; 16], effect: &[u8; 32],
) -> bool {
    tx > 0 && is_nonzero(consumer) && is_nonzero(attempt) && is_nonzero(effect)
}

/// Whether a database authorization that asks for Export satisfies the copy-export access and whole-label requirements.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (!needs_export || (admits_copy_export && all_labels)),
))]
pub(crate) fn export_admitted(needs_export: bool, admits_copy_export: bool, all_labels: bool) -> bool {
    !needs_export || (admits_copy_export && all_labels)
}

/// Whether a copy-export permit binds the required rights, unrestricted reader scope, and matching member key.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (needed_bits == expected_bits && unrestricted && key_matches),
))]
pub(crate) fn copy_actor_bound(
    needed_bits: u16, expected_bits: u16, unrestricted: bool, key_matches: bool,
) -> bool {
    needed_bits == expected_bits && unrestricted && key_matches
}

/// Whether a family member page is admitted: nonzero member id and strictly before chain expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (nonzero(member@) && now < expires_at),
))]
pub(crate) fn member_page_admitted(member: &[u8; 16], now: i64, expires_at: i64) -> bool {
    is_nonzero(member) && expires_at > now
}
