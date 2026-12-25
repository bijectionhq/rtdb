//! What a caller must hold before the Cell service looks at a request.
//!
//! The table takes nothing but the call and the caller's own right, so its refusal says nothing about any database. The Verus
//! area `cell_call_access` proves that a capability without Read gets only the envelope of its pool, and that only the public
//! root set and its rotation are served without a credential.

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
    GrantRoots,
    RotateGrantRoot,
    FeedPosition,
    PoolWatch,
    PoolHeadReplay,
    ArmedDeadlines,
    PendingOwnerCounterWakes,
    FiredDeadlines,
    ServingScope,
    WriterContinuation,
    Route,
    DatabaseEnd,
    ForkAttachable,
    RouteChanges,
    RouteSnapshot,
    PoolEnvelope,
    ConfirmScopes,
    Create,
    Drop,
    Fork,
    DiscardFork,
    Attach,
    Restore,
    SealTerminal,
    Suspend,
    ReadSuspension,
    ListForks,
    Resume,
    ReadLossHolds,
    DecideLossHolds,
}

/// Who a call is for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum OpenTo {
    /// Anybody. The call reads public material, or carries its own signatures.
    Anybody,
    /// Any capability of the cell.
    AnyCapability,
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
    /// A call without a credential.
    Public,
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
        CellCall::GrantRoots | CellCall::RotateGrantRoot => OpenTo::Anybody,
        CellCall::PoolEnvelope => OpenTo::AnyCapability,
        CellCall::WatchSession | CellCall::Heads | CellCall::SealsAfter | CellCall::RestoreChain | CellCall::ForkFilterOpening
        | CellCall::FeedPosition | CellCall::PoolWatch | CellCall::PoolHeadReplay | CellCall::ArmedDeadlines
        | CellCall::PendingOwnerCounterWakes | CellCall::FiredDeadlines | CellCall::ServingScope
        | CellCall::WriterContinuation | CellCall::Route | CellCall::DatabaseEnd | CellCall::ForkAttachable | CellCall::RouteChanges | CellCall::RouteSnapshot
        | CellCall::ConfirmScopes => OpenTo::Readers,
        CellCall::Create | CellCall::Drop | CellCall::Fork | CellCall::DiscardFork | CellCall::Attach | CellCall::Restore
        | CellCall::SealTerminal | CellCall::Suspend | CellCall::ReadSuspension | CellCall::ListForks | CellCall::Resume
        | CellCall::ReadLossHolds | CellCall::DecideLossHolds => OpenTo::Lifecycle,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == audience(call)))]
pub(super) fn open_to(call: CellCall) -> OpenTo {
    match call {
        CellCall::GrantRoots | CellCall::RotateGrantRoot => OpenTo::Anybody,
        CellCall::PoolEnvelope => OpenTo::AnyCapability,
        CellCall::WatchSession | CellCall::Heads | CellCall::SealsAfter | CellCall::RestoreChain | CellCall::ForkFilterOpening
        | CellCall::FeedPosition | CellCall::PoolWatch | CellCall::PoolHeadReplay | CellCall::ArmedDeadlines
        | CellCall::PendingOwnerCounterWakes | CellCall::FiredDeadlines | CellCall::ServingScope
        | CellCall::WriterContinuation | CellCall::Route | CellCall::DatabaseEnd | CellCall::ForkAttachable | CellCall::RouteChanges | CellCall::RouteSnapshot
        | CellCall::ConfirmScopes => OpenTo::Readers,
        CellCall::Create | CellCall::Drop | CellCall::Fork | CellCall::DiscardFork | CellCall::Attach | CellCall::Restore
        | CellCall::SealTerminal | CellCall::Suspend | CellCall::ReadSuspension | CellCall::ListForks | CellCall::Resume
        | CellCall::ReadLossHolds | CellCall::DecideLossHolds => OpenTo::Lifecycle,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Public == (audience(call) is Anybody),
        out is Watch == (call is WatchSession),
))]
pub(super) fn carriage(call: CellCall) -> Carriage {
    match (call, open_to(call)) {
        (CellCall::WatchSession, _) => Carriage::Watch,
        (_, OpenTo::Anybody) => Carriage::Public,
        _ => Carriage::Ordinary,
    }
}

/// `reads` says that the capability holds Read. A lifecycle order is refused here, because its own route checks it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Served == (audience(call) is AnyCapability || (audience(call) is Readers && reads)),
        out is NeedsRead == (audience(call) is Readers && !reads),
))]
pub(super) fn to_capability(call: CellCall, reads: bool) -> ToCapability {
    match open_to(call) {
        OpenTo::AnyCapability => ToCapability::Served,
        OpenTo::Readers => if reads { ToCapability::Served } else { ToCapability::NeedsRead },
        OpenTo::Anybody | OpenTo::Lifecycle => ToCapability::Refused,
    }
}
