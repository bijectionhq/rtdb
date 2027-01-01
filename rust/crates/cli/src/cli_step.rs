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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NvmeCacheRefusal {
    MissingDirectory,
    EmptyDirectory,
    MissingCapacity,
    InvalidCapacity,
}

/// Only omitting both flags disables the cache.
/// The outer option records flag presence and the inner option records a value token.
/// The caller parses that token as a nonzero capacity before handing over the result.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok(None) <==> (directory is None && capacity is None),
        match directory {
            None => capacity is Some ==> out == Err(NvmeCacheRefusal::MissingDirectory),
            Some(None) => out == Err(NvmeCacheRefusal::MissingDirectory),
            Some(Some(path)) => if vstd::utf8::encode_utf8(path@).len() == 0 {
                out == Err(NvmeCacheRefusal::EmptyDirectory)
            } else {
                match capacity {
                    None | Some(None) => out == Err(NvmeCacheRefusal::MissingCapacity),
                    Some(Some(Err(_))) => out == Err(NvmeCacheRefusal::InvalidCapacity),
                    Some(Some(Ok(bytes))) => out == Ok(Some((path, bytes))),
                }
            },
        },
))]
pub fn nvme_cache_request<T, E>(
    directory: Option<Option<&str>>,
    capacity: Option<Option<Result<T, E>>>,
) -> Result<Option<(&str, T)>, NvmeCacheRefusal> {
    let path = match directory {
        None if capacity.is_none() => return Ok(None),
        None | Some(None) => return Err(NvmeCacheRefusal::MissingDirectory),
        Some(Some(path)) => path,
    };
    if path.as_bytes().is_empty() {
        return Err(NvmeCacheRefusal::EmptyDirectory);
    }
    match capacity {
        None | Some(None) => Err(NvmeCacheRefusal::MissingCapacity),
        Some(Some(Err(_))) => Err(NvmeCacheRefusal::InvalidCapacity),
        Some(Some(Ok(bytes))) => Ok(Some((path, bytes))),
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OperatorCommand {
    Admin,
    Members,
    Move,
    Drain,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageCommand {
    DueSigningKey,
    DestroyedKeeperStore,
    EndedNodeLogs,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DomainCommand {
    BindPoolDomain,
    MoveDomainMedia,
    PoolDomains,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdmissionAction {
    Show,
    Set,
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Command {
    Help,
    Run,
    Operator(OperatorCommand),
    Storage(StorageCommand),
    Domain(DomainCommand),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if text@ == "help"@ || text@ == "--help"@ || text@ == "-h"@ { Some(Command::Help) }
        else if text@ == "run"@ { Some(Command::Run) }
        else if text@ == "admin"@ { Some(Command::Operator(OperatorCommand::Admin)) }
        else if text@ == "members"@ { Some(Command::Operator(OperatorCommand::Members)) }
        else if text@ == "move"@ { Some(Command::Operator(OperatorCommand::Move)) }
        else if text@ == "drain"@ { Some(Command::Operator(OperatorCommand::Drain)) }
        else if text@ == "due-signing-key"@ { Some(Command::Storage(StorageCommand::DueSigningKey)) }
        else if text@ == "destroyed-keeper-store"@ { Some(Command::Storage(StorageCommand::DestroyedKeeperStore)) }
        else if text@ == "ended-node-logs"@ { Some(Command::Storage(StorageCommand::EndedNodeLogs)) }
        else if text@ == "bind-pool-domain"@ { Some(Command::Domain(DomainCommand::BindPoolDomain)) }
        else if text@ == "move-domain-media"@ { Some(Command::Domain(DomainCommand::MoveDomainMedia)) }
        else if text@ == "pool-domains"@ { Some(Command::Domain(DomainCommand::PoolDomains)) }
        else { None },
))]
pub fn command(text: &str) -> Option<Command> {
    if text == "help" || text == "--help" || text == "-h" { Some(Command::Help) }
    else if text == "run" { Some(Command::Run) }
    else if text == "admin" { Some(Command::Operator(OperatorCommand::Admin)) }
    else if text == "members" { Some(Command::Operator(OperatorCommand::Members)) }
    else if text == "move" { Some(Command::Operator(OperatorCommand::Move)) }
    else if text == "drain" { Some(Command::Operator(OperatorCommand::Drain)) }
    else if text == "due-signing-key" { Some(Command::Storage(StorageCommand::DueSigningKey)) }
    else if text == "destroyed-keeper-store" { Some(Command::Storage(StorageCommand::DestroyedKeeperStore)) }
    else if text == "ended-node-logs" { Some(Command::Storage(StorageCommand::EndedNodeLogs)) }
    else if text == "bind-pool-domain" { Some(Command::Domain(DomainCommand::BindPoolDomain)) }
    else if text == "move-domain-media" { Some(Command::Domain(DomainCommand::MoveDomainMedia)) }
    else if text == "pool-domains" { Some(Command::Domain(DomainCommand::PoolDomains)) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if text@ == "show"@ { Some(AdmissionAction::Show) }
        else if text@ == "set"@ { Some(AdmissionAction::Set) }
        else { None },
))]
pub fn admission_action(text: &str) -> Option<AdmissionAction> {
    if text == "show" { Some(AdmissionAction::Show) }
    else if text == "set" { Some(AdmissionAction::Set) }
    else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn commands_do_not_cross_dispatch_families() {
    assert_eq!(command("--help"), Some(Command::Help));
    assert_eq!(command("move"), Some(Command::Operator(OperatorCommand::Move)));
    assert_eq!(command("move-domain-media"), Some(Command::Domain(DomainCommand::MoveDomainMedia)));
    assert_eq!(command("ended-node-logs"), Some(Command::Storage(StorageCommand::EndedNodeLogs)));
    assert_eq!(command("show"), None);
    assert_eq!(admission_action("show"), Some(AdmissionAction::Show));
    assert_eq!(admission_action("set"), Some(AdmissionAction::Set));
    assert_eq!(admission_action("move"), None);
}
