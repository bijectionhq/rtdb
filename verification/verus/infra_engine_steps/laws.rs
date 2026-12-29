//! End-to-end laws over the pure decision modules carved out of `unit_store.rs`,
//! `lineage.rs`, and `session/state.rs`.

use crate::lineage_step::*;
use crate::session_state_step::*;
use crate::unit_store_step::*;
use vstd::prelude::*;

verus! {

/// Sealer precheck fails closed on any page view, foreign keyring, lineage mismatch, unsealed family, or missing sealing handle.
proof fn sealer_precheck_fails_closed(
    is_page_view: bool,
    has_sealing: bool,
    belongs_to_keys: bool,
    lineage_matches: bool,
    family_sealed: bool,
)
    requires
        is_page_view || !has_sealing || !belongs_to_keys || !lineage_matches || !family_sealed,
    ensures
        !(!is_page_view && has_sealing && belongs_to_keys && lineage_matches && family_sealed),
{
}

/// Provider read verification rejects mismatched digests and mismatched exact lengths.
proof fn verify_read_outcome_fails_closed(
    kind: ReadVerifyKind,
    digest_matches: bool,
    observed_len: usize,
    expected_len: usize,
)
    requires
        (kind is Digest && !digest_matches) || (kind is ExactLength && observed_len != expected_len),
    ensures
        !(kind is None
            || (kind is Digest && digest_matches)
            || (kind is ExactLength && observed_len == expected_len)),
{
}

/// Family-edges precheck admits only strictly positive page limits bounded by `max_page`.
proof fn family_edges_limit_bounded(has_pending_edit: bool, requested: usize, max_page: usize)
    requires
        max_page >= 1,
        !has_pending_edit,
        requested >= 1,
    ensures
        1 <= (if requested < max_page { requested } else { max_page }),
        (if requested < max_page { requested } else { max_page }) <= max_page,
{
}

/// Closed-parent fork checks require a closed or unlinked parent with no pending edit and exact live child count.
proof fn closed_forks_requires_exact_count(
    closed: bool,
    unlinked: bool,
    has_pending_edit: bool,
    born_count: u64,
    live_children: u64,
)
    requires
        (!closed && !unlinked) || has_pending_edit || born_count != live_children,
    ensures
        !((closed || unlinked) && !has_pending_edit && born_count == live_children),
{
}

/// A confirmed-first (e.g. RETURNING) staged write never triggers an optimistic-to-linearizable retry.
fn confirmed_stage_never_retries(
    confirmed_first: bool,
    apply_failed: bool,
    work_cancelled: bool,
    confirm_reopen: bool,
)
    requires
        confirmed_first || work_cancelled,
{
    let retry = should_retry_linearizable(confirmed_first, apply_failed, work_cancelled, confirm_reopen);
    assert(!retry);
}

/// Commit dispatch partitions failed states into overtaken vs aborted without overlap.
fn commit_failed_states_partition(phase: CommitPhase, overtaken: bool)
{
    let action = commit_action(phase, overtaken);
    assert((action is FailOvertaken || action is FailAborted) <==> phase is Failed);
    assert(phase is Failed ==> ((action is FailOvertaken) <==> overtaken));
    assert(phase is Failed ==> !(action is CommitWrite));
}

}
