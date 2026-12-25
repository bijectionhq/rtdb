//! Pure verified command-line option parsing and dispatch rules for `rtdb-cli`.
//!
//! `verification/verus/infra_small_crates` mounts this file and Cargo Verus checks it in-place.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a `--<option>` flag is admitted for a command.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (in_own || (allows_operator && in_operator)),
))]
pub fn option_admitted(in_own: bool, allows_operator: bool, in_operator: bool) -> bool {
    in_own || (allows_operator && in_operator)
}

/// Whether a parsed flag consumes the next CLI token as its value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (has_next && !next_starts_with_dashes),
))]
pub fn flag_takes_value(has_next: bool, next_starts_with_dashes: bool) -> bool {
    has_next && !next_starts_with_dashes
}

/// Whether an operator identity uses the issuance function URL instead of static certificate files.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == has_identity_url,
))]
pub fn operator_uses_issuer(has_identity_url: bool) -> bool {
    has_identity_url
}

/// Validation result for `--ready-file` and `--parent-stdin` on `rtdb run`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LocalReadyDecision {
    RejectNonLocal,
    RejectParentStdinValue,
    None,
    RejectRelativePath,
    UsePath,
}

/// Validates `--ready-file` and `--parent-stdin` flags against whether the deployment is local.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RejectNonLocal <==> ((has_ready_flag || has_parent_stdin) && !is_local),
        out is RejectParentStdinValue <==> (!((has_ready_flag || has_parent_stdin) && !is_local) && parent_stdin_has_value),
        out is None <==> (!((has_ready_flag || has_parent_stdin) && !is_local) && !parent_stdin_has_value && !has_ready_flag),
        out is RejectRelativePath <==> (is_local && !parent_stdin_has_value && has_ready_flag && !ready_is_absolute),
        out is UsePath <==> (is_local && !parent_stdin_has_value && has_ready_flag && ready_is_absolute),
))]
pub fn local_ready_decision(
    has_ready_flag: bool,
    has_parent_stdin: bool,
    parent_stdin_has_value: bool,
    is_local: bool,
    ready_is_absolute: bool,
) -> LocalReadyDecision {
    if (has_ready_flag || has_parent_stdin) && !is_local {
        LocalReadyDecision::RejectNonLocal
    } else if parent_stdin_has_value {
        LocalReadyDecision::RejectParentStdinValue
    } else if !has_ready_flag {
        LocalReadyDecision::None
    } else if !ready_is_absolute {
        LocalReadyDecision::RejectRelativePath
    } else {
        LocalReadyDecision::UsePath
    }
}

/// Process log stream destination (`stderr` for local cells beside ready-file, `stdout` for cloud).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum LogDestination {
    Stderr,
    Stdout,
}

/// Selects the process log output stream from whether the configuration is a local cell.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stderr <==> is_local,
        out is Stdout <==> !is_local,
))]
pub fn process_log_destination(is_local: bool) -> LogDestination {
    if is_local {
        LogDestination::Stderr
    } else {
        LogDestination::Stdout
    }
}

/// Whether a Control `Reply::Members` payload answers for the requested pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pool_matches,
))]
pub fn members_pool_matches(pool_matches: bool) -> bool {
    pool_matches
}

/// Final consistency judgment after reading a cell's member pools twice.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum MembersSettlement {
    RejectCellMismatch,
    Settled,
    Unsettled,
}

/// Judges whether the second pool listing came from the same cell and kept the same pool list.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is RejectCellMismatch <==> !cell_matches,
        out is Settled <==> (cell_matches && pools_equal),
        out is Unsettled <==> (cell_matches && !pools_equal),
))]
pub fn members_settlement(cell_matches: bool, pools_equal: bool) -> MembersSettlement {
    if !cell_matches {
        MembersSettlement::RejectCellMismatch
    } else if pools_equal {
        MembersSettlement::Settled
    } else {
        MembersSettlement::Unsettled
    }
}

/// Result of a `store-admission set` RPC reply.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StoreAdmissionOutcome {
    Recorded,
    Moved,
}

/// Classifies a `store-admission set` reply as recorded or rejected due to a moved generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Recorded <==> recorded,
        out is Moved <==> !recorded,
))]
pub fn store_admission_outcome(recorded: bool) -> StoreAdmissionOutcome {
    if recorded {
        StoreAdmissionOutcome::Recorded
    } else {
        StoreAdmissionOutcome::Moved
    }
}
