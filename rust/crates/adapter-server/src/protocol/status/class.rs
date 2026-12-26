//! What the reasons of a refusal have in common: the status code, what is known of the attempt, and what is left of the
//! writer binding and of the retry key.
//!
//! `protocol::status::class` puts every reason in one class, so the three answers cannot be given apart from each other.
//! `verification/verus/refusal_effect` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Class {
    /// The writer or the way to it was lost. It is unknown what the attempt did, and whether the binding still reaches the writer.
    Lost,
    /// The call was stopped while its writer may have held it.
    Stopped,
    /// A fault, which can follow a write.
    Fault,
    /// The writer could not append its own decision, so nothing was written.
    OwnRecord,
    /// The write may stand, and its evidence cannot be shown yet.
    SealUnavailable,
    /// What the retry key decided cannot be answered here. Another attempt under it can still apply.
    KeyUnanswered,
    /// What the retry key decided cannot be answered, and nothing is decided under it again.
    KeyClosed,
    /// The writer epoch of the binding is over.
    EpochOver,
    /// The database ended or moved.
    DatabaseLeft,
    /// This node does not hold the writer.
    NotTheWriter,
    /// Refused for its size before it is ordered, on every send.
    TooLarge,
    /// The caller is not known.
    Unauthenticated,
    /// The caller may not ask for this.
    Forbidden,
    /// The request itself is wrong.
    BadRequest,
    /// This server does not offer it.
    Unsupported,
    /// Something is used up for now.
    Exhausted,
    /// What the request was decided on has changed.
    Overtaken,
    /// What the request names is not there.
    Absent,
    /// The caller withdrew it before it was decided.
    Withdrawn,
    /// This node cannot answer now. A later attempt or another node may.
    NotYet,
    /// The state of the database refuses it.
    StateForbids,
}

/// The status code that carries a refusal.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    Unavailable,
    Cancelled,
    Internal,
    FailedPrecondition,
    NotFound,
    InvalidArgument,
    Unauthenticated,
    PermissionDenied,
    Unimplemented,
    ResourceExhausted,
    Aborted,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: write_told = RTDB.Core.WriteTold.writerFenced
pub(crate) open spec fn writer_fenced(named: bool) -> bool {
    !named
}
}

/// A named fence belongs to the transaction. An unnamed one ends the writer epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is EpochOver <==> writer_fenced(named),
        out is StateForbids <==> named,
))]
pub(super) fn fenced(named: bool) -> Class {
    if named { Class::StateForbids } else { Class::EpochOver }
}

/// How a class is told.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns told(class)))]
pub(super) fn told(class: Class) -> Told {
    match class {
        Class::Lost | Class::SealUnavailable | Class::NotTheWriter | Class::NotYet => Told::Unavailable,
        Class::Stopped | Class::Withdrawn => Told::Cancelled,
        Class::Fault | Class::OwnRecord => Told::Internal,
        Class::KeyUnanswered | Class::KeyClosed | Class::EpochOver | Class::StateForbids => Told::FailedPrecondition,
        Class::DatabaseLeft | Class::Absent => Told::NotFound,
        Class::TooLarge | Class::BadRequest => Told::InvalidArgument,
        Class::Unauthenticated => Told::Unauthenticated,
        Class::Forbidden => Told::PermissionDenied,
        Class::Unsupported => Told::Unimplemented,
        Class::Exhausted => Told::ResourceExhausted,
        Class::Overtaken => Told::Aborted,
    }
}

/// The number of the gRPC status code. No refusal has 0, the code of a call that succeeded.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns number(code)))]
pub(super) fn number(code: Told) -> i32 {
    match code {
        Told::Cancelled => 1,
        Told::InvalidArgument => 3,
        Told::NotFound => 5,
        Told::PermissionDenied => 7,
        Told::ResourceExhausted => 8,
        Told::FailedPrecondition => 9,
        Told::Aborted => 10,
        Told::Unimplemented => 12,
        Told::Internal => 13,
        Told::Unavailable => 14,
        Told::Unauthenticated => 16,
    }
}

/// Whether it is unknown what a mutating backend did with the attempt.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns outcome_unknown(class)))]
pub(super) fn outcome_unknown(class: Class) -> bool {
    match class {
        Class::Lost | Class::Stopped | Class::Fault | Class::SealUnavailable | Class::KeyUnanswered | Class::KeyClosed => true,
        Class::EpochOver | Class::DatabaseLeft | Class::NotTheWriter | Class::TooLarge | Class::Unauthenticated
        | Class::Forbidden | Class::BadRequest | Class::Unsupported | Class::Exhausted | Class::Overtaken
        | Class::Absent | Class::Withdrawn | Class::NotYet | Class::StateForbids | Class::OwnRecord => false,
    }
}

/// Whether the writer binding of the session serves no later request.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns unbinds(class)))]
pub(super) fn unbinds(class: Class) -> bool {
    match class {
        Class::Lost | Class::EpochOver | Class::DatabaseLeft | Class::NotTheWriter => true,
        Class::Stopped | Class::Fault | Class::OwnRecord | Class::SealUnavailable | Class::KeyUnanswered | Class::KeyClosed
        | Class::TooLarge | Class::Unauthenticated | Class::Forbidden | Class::BadRequest | Class::Unsupported
        | Class::Exhausted | Class::Overtaken | Class::Absent | Class::Withdrawn | Class::NotYet | Class::StateForbids => false,
    }
}

/// Whether no retry under the same key applies, although an earlier send may have.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns retry_is_final(class)))]
pub(super) fn retry_is_final(class: Class) -> bool {
    match class {
        Class::KeyClosed | Class::TooLarge => true,
        Class::Lost | Class::Stopped | Class::Fault | Class::SealUnavailable | Class::KeyUnanswered | Class::EpochOver
        | Class::DatabaseLeft | Class::NotTheWriter | Class::Unauthenticated | Class::Forbidden | Class::BadRequest
        | Class::Unsupported | Class::Exhausted | Class::Overtaken | Class::Absent | Class::Withdrawn | Class::NotYet
        | Class::StateForbids | Class::OwnRecord => false,
    }
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    use super::{Told, number};

    #[test]
    fn every_code_has_its_grpc_number() {
        for (told, code) in [
            (Told::Unavailable, Code::Unavailable), (Told::Cancelled, Code::Cancelled), (Told::Internal, Code::Internal),
            (Told::FailedPrecondition, Code::FailedPrecondition), (Told::NotFound, Code::NotFound),
            (Told::InvalidArgument, Code::InvalidArgument), (Told::Unauthenticated, Code::Unauthenticated),
            (Told::PermissionDenied, Code::PermissionDenied), (Told::Unimplemented, Code::Unimplemented),
            (Told::ResourceExhausted, Code::ResourceExhausted), (Told::Aborted, Code::Aborted),
        ] {
            assert_eq!(Code::from(number(told)), code, "{told:?}");
        }
    }
}
