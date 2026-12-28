//! Every RPC that answers with a typed refusal, and what it can do to durable state.
//!
//! The effect of a refusal follows from this table. The match names every verb, so a new one is classified where it is added.
//! The Verus area `refusal_effect` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Verb {
    Query,
    Transact,
    TxStatus,
    Changes,
    AdvanceRetentionFloor,
    Capabilities,
    DatabaseStatus,
    Heads,
    RestoreChain,
    FeedPosition,
    PoolWatch,
    Route,
    RetirePool,
    RouteChanges,
    RouteSnapshot,
    PoolEnvelope,
    ConfirmScopes,
    Drop,
    Restore,
    Suspend,
    Resume,
    CreateDatabase,
    DeleteDatabase,
    ForkDatabase,
    RestoreDatabase,
    SuspendDatabase,
    ResumeDatabase,
}

/// What a verb can do to durable state.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Work {
    Reads,
    Changes,
    /// A write under the retry key of the caller. The effect of its refusal covers every attempt under that key, so only a
    /// writer that compared the receipt of the key can answer NOT_APPLIED.
    ChangesUnderKey,
    /// A lifecycle order, which its caller repeats under a retry key, an id or a name of its own. Only a process that knows that
    /// no attempt of the order was ever recorded can answer NOT_APPLIED, before and after the hand-off.
    ChangesByOrder,
}

#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns work(verb)))]
pub(crate) fn work(verb: Verb) -> Work {
    match verb {
        Verb::Transact | Verb::TxStatus => Work::ChangesUnderKey,
        Verb::AdvanceRetentionFloor => Work::Changes,
        Verb::RetirePool | Verb::Drop | Verb::Restore
        | Verb::Suspend | Verb::Resume | Verb::CreateDatabase
        | Verb::DeleteDatabase | Verb::ForkDatabase | Verb::RestoreDatabase | Verb::SuspendDatabase | Verb::ResumeDatabase => Work::ChangesByOrder,
        Verb::Query
        | Verb::Changes
        | Verb::Capabilities | Verb::DatabaseStatus
        | Verb::Heads | Verb::RestoreChain
        | Verb::FeedPosition | Verb::PoolWatch

        | Verb::Route | Verb::RouteChanges | Verb::RouteSnapshot | Verb::PoolEnvelope | Verb::ConfirmScopes
        => Work::Reads,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (work(verb) is ChangesUnderKey)))]
pub(crate) fn is_keyed_write(verb: Verb) -> bool {
    match work(verb) {
        Work::ChangesUnderKey => true,
        Work::Reads | Work::Changes | Work::ChangesByOrder => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (work(verb) is ChangesByOrder)))]
pub(crate) fn is_order(verb: Verb) -> bool {
    match work(verb) {
        Work::ChangesByOrder => true,
        Work::Reads | Work::Changes | Work::ChangesUnderKey => false,
    }
}

/// Whether the refusal of an order leaves open what an earlier attempt did. `settled`: no attempt of the order was ever
/// recorded, or its recorded decision is that it did nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (work(verb) is ChangesByOrder && !settled)))]
pub(crate) fn order_is_open(verb: Verb, settled: bool) -> bool {
    is_order(verb) && !settled
}

/// Whether a caller sends the verb again as the same write or order, so that a refusal speaks of every attempt at it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (work(verb) is ChangesUnderKey || work(verb) is ChangesByOrder)))]
pub(crate) fn is_repeatable(verb: Verb) -> bool {
    is_keyed_write(verb) || is_order(verb)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(work(verb) is Reads)))]
pub(crate) fn is_mutating(verb: Verb) -> bool {
    match work(verb) {
        Work::Changes | Work::ChangesUnderKey | Work::ChangesByOrder => true,
        Work::Reads => false,
    }
}

/// Both query frontends share the scan lane for the lifetime of the response.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> verb is Query))]
pub(crate) fn needs_scan_permit(verb: Verb) -> bool {
    matches!(verb, Verb::Query)
}
