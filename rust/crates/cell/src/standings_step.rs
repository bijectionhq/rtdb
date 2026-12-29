//! Standing projections, revision checks and the outcome of retention edits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_log::{MutationError, StorageRefusal};
use rtdb_storage_encoding::coord::{Lsn, Version};
#[cfg(verus_keep_ghost)]
use rtdb_value::error::Kind;
use rtdb_value::error::{Anomaly, AnomalyCategory};

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cause {
    /// The edit may be in force.
    Unknown,
    Damaged,
    Gone,
    Denied,
    Decided,
    Passing,
}

/// An edit whose write may have landed is never told as refused.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> doubted,
        !doubted ==> out == match category {
            AnomalyCategory::Fault => Cause::Damaged,
            AnomalyCategory::NotFound => Cause::Gone,
            AnomalyCategory::Forbidden => Cause::Denied,
            AnomalyCategory::Incorrect | AnomalyCategory::Conflict | AnomalyCategory::Unsupported => Cause::Decided,
            AnomalyCategory::Busy | AnomalyCategory::Unavailable | AnomalyCategory::Interrupted => Cause::Passing,
        },
))]
pub(super) fn cause(doubted: bool, category: AnomalyCategory) -> Cause {
    if doubted { return Cause::Unknown; }
    match category {
        AnomalyCategory::Fault => Cause::Damaged,
        AnomalyCategory::NotFound => Cause::Gone,
        AnomalyCategory::Forbidden => Cause::Denied,
        AnomalyCategory::Incorrect | AnomalyCategory::Conflict | AnomalyCategory::Unsupported => Cause::Decided,
        AnomalyCategory::Busy | AnomalyCategory::Unavailable | AnomalyCategory::Interrupted => Cause::Passing,
    }
}

/// Whether the record changed since the edit was decided.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held != decided_on))]
pub(super) fn moved_on(held: u64, decided_on: u64) -> bool {
    held != decided_on
}

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn floor_view(position: u64, time: Option<i64>, frame: Option<u64>) -> Option<(u64, Option<i64>, u64)> {
    match frame { Some(at) => Some((position, time, at)), None => None }
}

pub(super) open spec fn read_error(reason: Cause) -> StorageRefusal {
    match reason {
        Cause::Damaged => StorageRefusal::IntegrityFault,
        Cause::Gone => StorageRefusal::Gone,
        Cause::Denied => StorageRefusal::Unauthorized,
        Cause::Decided => StorageRefusal::Invalid,
        Cause::Passing | Cause::Unknown => StorageRefusal::Transient,
    }
}

/// A retired database or a departed route is gone. Only a missing record can yield NotFound.
pub(super) open spec fn standing_refusal(kind: Kind) -> StorageRefusal {
    match kind {
        Kind::Fault(_) => StorageRefusal::IntegrityFault,
        Kind::NotFound(_) => StorageRefusal::Gone,
        Kind::Route(_) => if kind.left() { StorageRefusal::Gone } else { StorageRefusal::Transient },
        Kind::Forbidden(_) => StorageRefusal::Unauthorized,
        Kind::Incorrect(_) | Kind::Conflict(_) | Kind::Unsupported(_) => StorageRefusal::Invalid,
        Kind::Busy(_) | Kind::Unavailable(_) | Kind::Interrupted(_) => StorageRefusal::Transient,
    }
}
}

/// A read changes nothing even when an earlier use of the store is in doubt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == read_error(reason)))]
pub(super) fn refusal(reason: Cause) -> StorageRefusal {
    match reason {
        Cause::Damaged => StorageRefusal::IntegrityFault,
        Cause::Gone => StorageRefusal::Gone,
        Cause::Denied => StorageRefusal::Unauthorized,
        Cause::Decided => StorageRefusal::Invalid,
        Cause::Unknown | Cause::Passing => StorageRefusal::Transient,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> reason is Unknown,
        !(reason is Unknown) ==> out == MutationError::Refused(read_error(reason)),
))]
pub(super) fn unwritten(reason: Cause) -> MutationError {
    match reason {
        Cause::Unknown => MutationError::Unknown,
        known => MutationError::Refused(refusal(known)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        refused.is_doubted() ==> out == StorageRefusal::Transient,
        !refused.is_doubted() ==> out == standing_refusal(refused.kind),
        !(out is NotFound),
))]
pub(super) fn read_refusal(refused: Anomaly) -> StorageRefusal {
    refusal(cause(refused.prior_use_unknown(), refused.category()))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Unknown <==> refused.is_doubted(),
        !refused.is_doubted() ==> out == MutationError::Refused(standing_refusal(refused.kind)),
))]
pub(super) fn edit_error(refused: Anomaly) -> MutationError {
    unwritten(cause(refused.prior_use_unknown(), refused.category()))
}

pub(super) enum ServiceState<F> {
    Serving,
    Suspending,
    Suspended(F),
    Resuming,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> service is Suspended,
        match service { ServiceState::Suspended(fence) => out == Some(fence), _ => out == None },
))]
pub(super) fn suspended_at<F>(service: ServiceState<F>) -> Option<F> {
    match service {
        ServiceState::Suspended(fence) => Some(fence),
        ServiceState::Serving | ServiceState::Suspending | ServiceState::Resuming => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held { Some(value) => Ok(value), None => Err(StorageRefusal::NotFound) },
))]
pub(super) fn observed<T>(held: Option<T>) -> Result<T, StorageRefusal> {
    match held {
        Some(value) => Ok(value),
        None => Err(StorageRefusal::NotFound),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observation {
        Ok(value) => Ok(Some(value)),
        Err(error) => if error is NotFound { Ok(None) } else { Err(error) },
    },
))]
pub(super) fn read<T>(observation: Result<T, StorageRefusal>) -> Result<Option<T>, StorageRefusal> {
    match observation {
        Ok(value) => Ok(Some(value)),
        Err(StorageRefusal::NotFound) => Ok(None),
        Err(error) => Err(error),
    }
}

/// A stale edit can only acknowledge a fact already stated by this revision.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> stated == Ok(true),
        stated != Ok(true) ==> out == Err(MutationError::Refused(StorageRefusal::Changed)),
))]
pub(super) fn replay<E>(stated: Result<bool, E>) -> Result<(), MutationError> {
    match stated {
        Ok(true) => Ok(()),
        Ok(false) | Err(_) => Err(MutationError::Refused(StorageRefusal::Changed)),
    }
}

/// Once applied, neither a failed read nor a damaged view can rule out the edit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match result { Ok(value) => Ok(value), Err(_) => Err(MutationError::Unknown) },
))]
pub(super) fn readback<T, E>(result: Result<T, E>) -> Result<T, MutationError> {
    match result {
        Ok(value) => Ok(value),
        Err(_) => Err(MutationError::Unknown),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match evidence { Some(p) => Some((successor, p)), None => None },
))]
pub(super) fn loss<S, P>(successor: S, evidence: Option<P>) -> Option<(S, P)> {
    match evidence {
        Some(p) => Some((successor, p)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == floor_view(position, time, frame),
))]
pub(super) fn floor(position: u64, time: Option<i64>, frame: Option<u64>) -> Option<(u64, Option<i64>, u64)> {
    match frame {
        Some(at) => Some((position, time, at)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match frame {
        Some(at) => Some((Version(position), time_micros, Lsn(at))),
        None => None,
    },
))]
pub(super) fn typed_floor(position: u64, time_micros: Option<i64>, frame: Option<u64>) -> Option<(Version, Option<i64>, Lsn)> {
    match floor(position, time_micros, frame) {
        Some((version, time, at)) => Some((Version(version), time, Lsn(at))),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (position, time, Some(frame)),
        floor_view(out.0, out.1, out.2) == Some((position, time, frame)),
))]
pub(super) fn raise_floor(position: u64, time: Option<i64>, frame: u64) -> (u64, Option<i64>, Option<u64>) {
    (position, time, Some(frame))
}

pub(super) enum Write { Stands, Conflict, Applied }
pub(super) enum Source { Held, ReadBack }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Ok(Source::Held) <==> write is Stands,
        out == Ok(Source::ReadBack) <==> write is Applied,
        out == Err(MutationError::Refused(StorageRefusal::Changed)) <==> write is Conflict,
))]
pub(super) fn source(write: Write) -> Result<Source, MutationError> {
    match write {
        Write::Stands => Ok(Source::Held),
        Write::Conflict => Err(MutationError::Refused(StorageRefusal::Changed)),
        Write::Applied => Ok(Source::ReadBack),
    }
}
