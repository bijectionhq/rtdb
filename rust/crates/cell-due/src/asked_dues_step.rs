//! Work that follows a database and the ledger identities retained by an erase request.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::due_kind::DueKind;

pub(crate) enum Work {
    Erase,
    Collect,
    Maintain,
    CloseHold,
    SettleHoldLease,
    AfterErase,
}

pub(crate) enum Ledger<T> {
    ReviewArchive(u64),
    RouterRetirement,
    RewriteCondemned(T),
    DestroyFrames(T),
}

pub(crate) enum Follow<T> {
    ReviewArchive,
    RouterRetirement,
    RewriteCondemned(T),
    DestroyFrames(T),
}

pub(crate) enum Debt<T> {
    ReviewArchive(T),
    RouterRetirement(T),
    RewriteCondemned { issuer: T, reader: T, due: i64 },
    DestroyFrames { issuer: T, member: T, due: i64 },
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn stripped<T>(entry: Ledger<T>) -> Follow<T> {
    match entry {
        Ledger::ReviewArchive(_) => Follow::ReviewArchive,
        Ledger::RouterRetirement => Follow::RouterRetirement,
        Ledger::RewriteCondemned(id) => Follow::RewriteCondemned(id),
        Ledger::DestroyFrames(id) => Follow::DestroyFrames(id),
    }
}

pub(crate) open spec fn ledger_owner<T>(database: T, purpose: Follow<T>) -> T {
    match purpose {
        Follow::RewriteCondemned(id) => id,
        Follow::ReviewArchive | Follow::RouterRetirement | Follow::DestroyFrames(_) => database,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Err <==> crate::due_kind::asks_about_a_step_here(kind),
        out == Ok(None) <==> (kind is RowDeadline || kind is ReactionConversion || kind is RowExpiry
            || kind is HeldCopies || kind is IndexExpiry),
        out == Ok(Some(Work::Erase)) <==> kind is Erasure,
        out == Ok(Some(Work::Collect)) <==> (kind is Collect || kind is PinExpiry),
        out == Ok(Some(Work::Maintain)) <==> kind is Maintenance,
        out == Ok(Some(Work::CloseHold)) <==> kind is ScopeJob,
        out == Ok(Some(Work::SettleHoldLease)) <==> kind is Awake,
        out == Ok(Some(Work::AfterErase)) <==> kind is AfterErase,
))]
pub(crate) fn request_for(kind: DueKind) -> Result<Option<Work>, ()> {
    match kind {
        DueKind::Erasure => Ok(Some(Work::Erase)),
        DueKind::Collect | DueKind::PinExpiry => Ok(Some(Work::Collect)),
        DueKind::Maintenance => Ok(Some(Work::Maintain)),
        DueKind::ScopeJob => Ok(Some(Work::CloseHold)),
        DueKind::Awake => Ok(Some(Work::SettleHoldLease)),
        DueKind::AfterErase => Ok(Some(Work::AfterErase)),
        DueKind::RowDeadline | DueKind::ReactionConversion | DueKind::RowExpiry
        | DueKind::HeldCopies | DueKind::IndexExpiry => Ok(None),
        DueKind::Unbound | DueKind::Fork | DueKind::ForkStaging | DueKind::ForkEdge | DueKind::LateBirth
        | DueKind::Dispose | DueKind::RegisterDisposal | DueKind::Restore => Err(()),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stripped(entry),
))]
pub(crate) fn purpose<T>(entry: Ledger<T>) -> Follow<T> {
    match entry {
        Ledger::ReviewArchive(_) => Follow::ReviewArchive,
        Ledger::RouterRetirement => Follow::RouterRetirement,
        Ledger::RewriteCondemned(issuer) => Follow::RewriteCondemned(issuer),
        Ledger::DestroyFrames(member) => Follow::DestroyFrames(member),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position, stripped(entry)),
))]
pub(crate) fn asked_at<T>(position: u64, entry: Ledger<T>) -> (u64, Follow<T>) {
    (position, purpose(entry))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ledger_owner(database, purpose),
))]
pub(crate) fn issuer<T>(database: T, purpose: Follow<T>) -> T {
    match purpose {
        Follow::RewriteCondemned(issuer) => issuer,
        Follow::ReviewArchive | Follow::RouterRetirement | Follow::DestroyFrames(_) => database,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Debt::RewriteCondemned { issuer, reader, due }),
))]
pub(crate) fn rewrite<T>(reader: T, issuer: T, due: i64) -> Debt<T> {
    Debt::RewriteCondemned { issuer, reader, due }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Debt::DestroyFrames { issuer, member, due }),
))]
pub(crate) fn destroy<T>(issuer: T, member: T, due: i64) -> Debt<T> {
    Debt::DestroyFrames { issuer, member, due }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures purpose is ReviewArchive ==> out == Debt::ReviewArchive(database),
        purpose is RouterRetirement ==> out == Debt::RouterRetirement(database),
        purpose matches Follow::RewriteCondemned(id) ==>
            out == (Debt::RewriteCondemned { issuer: id, reader: database, due }),
        purpose matches Follow::DestroyFrames(id) ==>
            out == (Debt::DestroyFrames { issuer: database, member: id, due }),
))]
pub(crate) fn owed<T>(database: T, purpose: Follow<T>, due: i64) -> Debt<T> {
    match purpose {
        Follow::ReviewArchive => Debt::ReviewArchive(database),
        Follow::RouterRetirement => Debt::RouterRetirement(database),
        Follow::RewriteCondemned(issuer) => rewrite(database, issuer, due),
        Follow::DestroyFrames(member) => destroy(database, member, due),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
pub(crate) fn immediate() -> i64 {
    0
}
