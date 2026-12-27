//! What a caller must hold before the Cell service looks at a request.
//!
//! The directory requires Read and lifecycle observations have their own grant check.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A call of `rtdb.cell.v1.Cell`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CellCall {
    WatchSession,
    Heads,
    SealsAfter,
    RestoreChain,
    ForkFilterOpening,
    ArmedDeadlines,
    FiredDeadlines,
    ServingScope,
    WriterContinuation,
    DatabaseEnd,
    ConfirmScopes,
    ReadSuspension,
    ListForks,
}

/// Who a call is for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum OpenTo {
    /// A capability with the Read right. The route then checks each database that the request names.
    Readers,
    /// The callers that the lifecycle route binds and checks.
    Lifecycle,
}

/// How the listener admits a call.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Carriage {
    /// A long session on a direct connection with a client certificate.
    Watch,
    Ordinary,
}

/// What a capability gets from a call that is not a lifecycle order.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ToCapability {
    Served,
    NeedsRead,
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn audience(call: CellCall) -> OpenTo {
    match call {
        CellCall::WatchSession | CellCall::Heads | CellCall::SealsAfter | CellCall::RestoreChain | CellCall::ForkFilterOpening
        | CellCall::ArmedDeadlines | CellCall::FiredDeadlines | CellCall::ServingScope
        | CellCall::WriterContinuation | CellCall::DatabaseEnd | CellCall::ConfirmScopes => OpenTo::Readers,
        CellCall::ReadSuspension | CellCall::ListForks => OpenTo::Lifecycle,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == audience(call)))]
pub(super) fn open_to(call: CellCall) -> OpenTo {
    match call {
        CellCall::WatchSession | CellCall::Heads | CellCall::SealsAfter | CellCall::RestoreChain | CellCall::ForkFilterOpening
        | CellCall::ArmedDeadlines | CellCall::FiredDeadlines | CellCall::ServingScope
        | CellCall::WriterContinuation | CellCall::DatabaseEnd | CellCall::ConfirmScopes => OpenTo::Readers,
        CellCall::ReadSuspension | CellCall::ListForks => OpenTo::Lifecycle,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ordinary == !(call is WatchSession),
        out is Watch == (call is WatchSession),
))]
pub(super) fn carriage(call: CellCall) -> Carriage {
    match call {
        CellCall::WatchSession => Carriage::Watch,
        CellCall::Heads | CellCall::SealsAfter | CellCall::RestoreChain | CellCall::ForkFilterOpening
        | CellCall::ArmedDeadlines | CellCall::FiredDeadlines | CellCall::ServingScope | CellCall::WriterContinuation
        | CellCall::DatabaseEnd | CellCall::ConfirmScopes | CellCall::ReadSuspension | CellCall::ListForks => Carriage::Ordinary,
    }
}

/// `reads` says that the capability holds Read. A lifecycle observation is refused here, because its own route checks it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Served == (audience(call) is Readers && reads),
        out is NeedsRead == (audience(call) is Readers && !reads),
))]
pub(super) fn to_capability(call: CellCall, reads: bool) -> ToCapability {
    match open_to(call) {
        OpenTo::Readers => if reads { ToCapability::Served } else { ToCapability::NeedsRead },
        OpenTo::Lifecycle => ToCapability::Refused,
    }
}
