//! Only the watch session streams commands. Each unary route retains its original method.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::call_step::CellCall;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Unary {
    Heads,
    SealsAfter,
    RestoreChain,
    ServingScope,
    WriterContinuation,
    ConfirmScopes,
    DatabaseEnd,
    ReadSuspension,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Dispatch {
    Watch,
    Unary(Unary),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn method(route: Dispatch) -> CellCall {
    match route {
        Dispatch::Watch => CellCall::WatchSession,
        Dispatch::Unary(Unary::Heads) => CellCall::Heads,
        Dispatch::Unary(Unary::SealsAfter) => CellCall::SealsAfter,
        Dispatch::Unary(Unary::RestoreChain) => CellCall::RestoreChain,
        Dispatch::Unary(Unary::ServingScope) => CellCall::ServingScope,
        Dispatch::Unary(Unary::WriterContinuation) => CellCall::WriterContinuation,
        Dispatch::Unary(Unary::ConfirmScopes) => CellCall::ConfirmScopes,
        Dispatch::Unary(Unary::DatabaseEnd) => CellCall::DatabaseEnd,
        Dispatch::Unary(Unary::ReadSuspension) => CellCall::ReadSuspension,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        method(out) == call,
        (out is Watch) == (call is WatchSession),
))]
pub(super) fn dispatch_route(call: CellCall) -> Dispatch {
    match call {
        CellCall::WatchSession => Dispatch::Watch,
        CellCall::Heads => Dispatch::Unary(Unary::Heads),
        CellCall::SealsAfter => Dispatch::Unary(Unary::SealsAfter),
        CellCall::RestoreChain => Dispatch::Unary(Unary::RestoreChain),
        CellCall::ServingScope => Dispatch::Unary(Unary::ServingScope),
        CellCall::WriterContinuation => Dispatch::Unary(Unary::WriterContinuation),
        CellCall::ConfirmScopes => Dispatch::Unary(Unary::ConfirmScopes),
        CellCall::DatabaseEnd => Dispatch::Unary(Unary::DatabaseEnd),
        CellCall::ReadSuspension => Dispatch::Unary(Unary::ReadSuspension),
    }
}
