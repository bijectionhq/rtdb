//! Effect, limits, diagnostic payloads and remedies for the shared error envelope.
//! The caller action comes from Anomaly::class.

#![allow(unexpected_cfgs)]
// The prover reads a match, and no combinator of Option.
#![allow(clippy::manual_map)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::error::{
    public,
    BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind, OutcomeEffect,
    Overload, PublicationMoveCause, Remedy, Repeat, RouteRefusal, UnavailableKind,
    UnsupportedKind,
};
use rtdb_value::timestamp::Timestamp;

/// Decoding separates a public detail from an ordinary kind and from fields carried by the envelope.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Decoded {
    Detail(public::Detail),
    Native(Kind),
    Erased,
}

#[cfg(verus_keep_ghost)]
verus! {
/// ErrorKind and KeyState numbers in rtdb.error.v1. Only a reported unknown outcome can carry a retry anchor.
pub(super) open spec fn decoded(
    kind: i32, key: i32, receipt: Option<u64>, spent: bool, feature: bool, limit: Option<LimitKind>, overload: Option<Overload>,
) -> Decoded {
    match kind {
        1 => if key == 4 { Decoded::Detail(public::KEY_CONFLICT) }
            else if spent { Decoded::Detail(public::FORK_ID_SPENT) }
            else { Decoded::Native(Kind::Conflict(ConflictKind::Conflict)) },
        2 => Decoded::Detail(public::ASSERT_FAILED),
        3 => Decoded::Detail(public::DUPLICATE),
        4 => Decoded::Detail(public::CAPACITY_EXCEEDED),
        5 => Decoded::Native(Kind::Forbidden(ForbiddenKind::PermissionDenied)),
        6 => Decoded::Native(Kind::NotFound(NotFoundKind::NotFound)),
        7 => Decoded::Detail(public::NAME_TAKEN),
        8 => if feature { Decoded::Native(Kind::Unsupported(UnsupportedKind::Unsupported)) }
            else { Decoded::Native(Kind::Incorrect(IncorrectKind::Invalid)) },
        9 => Decoded::Native(Kind::Conflict(ConflictKind::RankedContinuationStale)),
        10 => Decoded::Native(Kind::NotFound(NotFoundKind::NotRetained)),
        11 => Decoded::Erased,
        12 => Decoded::Native(Kind::Incorrect(IncorrectKind::LimitExceeded(
            match limit { Some(which) => which, None => LimitKind::RequestSize },
        ))),
        13 => Decoded::Native(Kind::Busy(match overload {
            Some(dimension) => BusyKind::Overloaded(dimension),
            None => BusyKind::Busy,
        })),
        14 => Decoded::Native(Kind::Unavailable(UnavailableKind::Unavailable)),
        15 => match (key, receipt) {
            (1, _) => Decoded::Native(Kind::NotFound(NotFoundKind::KeyExpired)),
            (2, Some(position)) => Decoded::Native(Kind::Conflict(ConflictKind::RetryUnverifiable { position })),
            (3, _) => Decoded::Native(Kind::Conflict(ConflictKind::RetryAnotherPlace)),
            _ => Decoded::Detail(public::OUTCOME_UNKNOWN),
        },
        _ => Decoded::Detail(public::OUTCOME_UNKNOWN),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decoded(kind, key, receipt, spent, feature, limit, overload),
))]
pub(super) fn decode_step(
    kind: i32, key: i32, receipt: Option<u64>, spent: bool, feature: bool, limit: Option<LimitKind>, overload: Option<Overload>,
) -> Decoded {
    match (kind, key) {
        (15, 2) => match receipt {
            Some(position) => Decoded::Native(Kind::Conflict(ConflictKind::RetryUnverifiable { position })),
            None => Decoded::Detail(public::OUTCOME_UNKNOWN),
        },
        (15, 1) => Decoded::Native(Kind::NotFound(NotFoundKind::KeyExpired)),
        (15, 3) => Decoded::Native(Kind::Conflict(ConflictKind::RetryAnotherPlace)),
        (1, 4) => Decoded::Detail(public::KEY_CONFLICT),
        (1, _) if spent => Decoded::Detail(public::FORK_ID_SPENT),
        (1, _) => Decoded::Native(Kind::Conflict(ConflictKind::Conflict)),
        (2, _) => Decoded::Detail(public::ASSERT_FAILED),
        (3, _) => Decoded::Detail(public::DUPLICATE),
        (4, _) => Decoded::Detail(public::CAPACITY_EXCEEDED),
        (5, _) => Decoded::Native(Kind::Forbidden(ForbiddenKind::PermissionDenied)),
        (6, _) => Decoded::Native(Kind::NotFound(NotFoundKind::NotFound)),
        (7, _) => Decoded::Detail(public::NAME_TAKEN),
        (8, _) if feature => Decoded::Native(Kind::Unsupported(UnsupportedKind::Unsupported)),
        (8, _) => Decoded::Native(Kind::Incorrect(IncorrectKind::Invalid)),
        (9, _) => Decoded::Native(Kind::Conflict(ConflictKind::RankedContinuationStale)),
        (10, _) => Decoded::Native(Kind::NotFound(NotFoundKind::NotRetained)),
        (11, _) => Decoded::Erased,
        (12, _) => {
            let which = match limit { Some(which) => which, None => LimitKind::RequestSize };
            Decoded::Native(Kind::Incorrect(IncorrectKind::LimitExceeded(which)))
        }
        (13, _) => match overload {
            Some(dimension) => Decoded::Native(Kind::Busy(BusyKind::Overloaded(dimension))),
            None => Decoded::Native(Kind::Busy(BusyKind::Busy)),
        },
        (14, _) => Decoded::Native(Kind::Unavailable(UnavailableKind::Unavailable)),
        _ => Decoded::Detail(public::OUTCOME_UNKNOWN),
    }
}

/// The number that names `effect` in an error and in a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    effect is NotApplied ==> out == 1,
    effect is MayHaveApplied ==> out == 2,
))]
pub fn effect_number(effect: OutcomeEffect) -> i32 {
    match effect {
        OutcomeEffect::NotApplied => 1,
        OutcomeEffect::MayHaveApplied => 2,
    }
}

/// What the effect of an error says. Only the number that says so tells that nothing was applied. Without an effect, and
/// with a number that this build does not know, the outcome is unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NotApplied <==> effect == Some(1i32),
))]
pub fn effect_told(effect: Option<i32>) -> OutcomeEffect {
    match effect {
        Some(1) => OutcomeEffect::NotApplied,
        _ => OutcomeEffect::MayHaveApplied,
    }
}

/// The number of `rtdb.error.v1.LimitKind` that names `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures limit_of(out) == Some(limit)))]
pub fn limit_number(limit: LimitKind) -> i32 {
    match limit {
        LimitKind::MemoryBudget => 1,
        LimitKind::Configuration => 2,
        LimitKind::Program => 3,
        LimitKind::MessageSize => 4,
        LimitKind::RequestSize => 5,
        LimitKind::QuerySpill => 6,
        LimitKind::BatchSize => 7,
        LimitKind::KeySize => 8,
        LimitKind::RowCount => 9,
        LimitKind::PinRead => 12,
        LimitKind::PinDurable => 13,
        LimitKind::PinSystem => 14,
        LimitKind::PinAccount => 15,
        LimitKind::RecordSize => 16,
        LimitKind::SeriesBytes => 17,
    }
}

/// `None` for no number and for one that this build does not know.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns limit_of(number)))]
pub fn limit_of(number: i32) -> Option<LimitKind> {
    match number {
        1 => Some(LimitKind::MemoryBudget),
        2 => Some(LimitKind::Configuration),
        3 => Some(LimitKind::Program),
        4 => Some(LimitKind::MessageSize),
        5 => Some(LimitKind::RequestSize),
        6 => Some(LimitKind::QuerySpill),
        7 => Some(LimitKind::BatchSize),
        8 => Some(LimitKind::KeySize),
        9 => Some(LimitKind::RowCount),
        12 => Some(LimitKind::PinRead),
        13 => Some(LimitKind::PinDurable),
        14 => Some(LimitKind::PinSystem),
        15 => Some(LimitKind::PinAccount),
        16 => Some(LimitKind::RecordSize),
        17 => Some(LimitKind::SeriesBytes),
        _ => None,
    }
}

/// The number of `rtdb.v1.tables.Refusal.LimitKind` that names `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures refused_limit_of(out) == Some(limit)))]
pub fn refused_limit_number(limit: LimitKind) -> i32 {
    match limit {
        LimitKind::BatchSize => 8,
        LimitKind::MemoryBudget => 15,
        LimitKind::Configuration => 16,
        LimitKind::Program => 17,
        LimitKind::MessageSize => 18,
        LimitKind::RequestSize => 19,
        LimitKind::QuerySpill => 20,
        LimitKind::KeySize => 21,
        LimitKind::RowCount => 22,
        LimitKind::PinRead => 23,
        LimitKind::PinDurable => 24,
        LimitKind::PinSystem => 25,
        LimitKind::PinAccount => 26,
        LimitKind::RecordSize => 27,
        LimitKind::SeriesBytes => 28,
    }
}

/// A bound of the protocol alone has no limit here. `None` for no number and for one that this build does not know.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns refused_limit_of(number)))]
pub fn refused_limit_of(number: i32) -> Option<LimitKind> {
    match number {
        8 => Some(LimitKind::BatchSize),
        15 => Some(LimitKind::MemoryBudget),
        16 => Some(LimitKind::Configuration),
        17 => Some(LimitKind::Program),
        18 => Some(LimitKind::MessageSize),
        19 => Some(LimitKind::RequestSize),
        20 => Some(LimitKind::QuerySpill),
        21 => Some(LimitKind::KeySize),
        22 => Some(LimitKind::RowCount),
        23 => Some(LimitKind::PinRead),
        24 => Some(LimitKind::PinDurable),
        25 => Some(LimitKind::PinSystem),
        26 => Some(LimitKind::PinAccount),
        27 => Some(LimitKind::RecordSize),
        28 => Some(LimitKind::SeriesBytes),
        _ => None,
    }
}

/// The number that names `dimension` in an error and in a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures overload_of(out) == Some(dimension)))]
pub fn overload_number(dimension: Overload) -> i32 {
    match dimension {
        Overload::AwakeState => 1,
        Overload::WakesInFlight => 2,
        Overload::Forks => 3,
        Overload::Connections => 4,
        Overload::ShareStreams => 5,
        Overload::ShareBytes => 6,
        Overload::UnpublishedBytes => 7,
        Overload::CompactionBacklog => 8,
        Overload::IoLane => 9,
        Overload::Erase => 10,
        Overload::Pins => 11,
        Overload::WatchSessionBytes => 12,
        Overload::ChangeFeedBytes => 13,
    }
}

/// `None` for no number and for one that this build does not know.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns overload_of(number)))]
pub fn overload_of(number: i32) -> Option<Overload> {
    match number {
        1 => Some(Overload::AwakeState),
        2 => Some(Overload::WakesInFlight),
        3 => Some(Overload::Forks),
        4 => Some(Overload::Connections),
        5 => Some(Overload::ShareStreams),
        6 => Some(Overload::ShareBytes),
        7 => Some(Overload::UnpublishedBytes),
        8 => Some(Overload::CompactionBacklog),
        9 => Some(Overload::IoLane),
        10 => Some(Overload::Erase),
        11 => Some(Overload::Pins),
        12 => Some(Overload::WatchSessionBytes),
        13 => Some(Overload::ChangeFeedBytes),
        _ => None,
    }
}


/// The number that names `cause` in an error and in a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures move_cause_of(out) == Some(cause)))]
pub fn move_cause_number(cause: PublicationMoveCause) -> i32 {
    match cause {
        PublicationMoveCause::Manifest => 1,
        PublicationMoveCause::Root => 2,
        PublicationMoveCause::Placement => 3,
        PublicationMoveCause::Lease => 4,
    }
}

/// `None` for no number and for one that this build does not know.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns move_cause_of(number)))]
pub fn move_cause_of(number: i32) -> Option<PublicationMoveCause> {
    match number {
        1 => Some(PublicationMoveCause::Manifest),
        2 => Some(PublicationMoveCause::Root),
        3 => Some(PublicationMoveCause::Placement),
        4 => Some(PublicationMoveCause::Lease),
        _ => None,
    }
}

/// How a staged publication ended, as an error carries it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Release {
    pub position: u64,
    pub cap: Option<u64>,
    pub released_bytes: Option<u64>,
}

/// The fields of an error that say its kind.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct KindForm {
    pub limit: Option<i32>,
    pub overload: Option<i32>,
    pub move_cause: Option<i32>,
    pub receipt_position: Option<u64>,
    pub release: Option<Release>,
    pub erased_unit: Option<Vec<u8>>,
}

/// The fields of a remedy.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct RemedyForm {
    pub repeat: i32,
    pub cause: i32,
    pub earliest_until_micros: Option<i64>,
    pub greatest_position: Option<u64>,
    pub least_position: Option<u64>,
    pub greatest_retain_seconds: Option<u64>,
    pub restore_id: Option<[u8; 32]>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A writer must leave every payload slot unrelated to the cause empty.
pub open spec fn no_spare_values(form: RemedyForm) -> bool {
    &&& (form.cause != 1 ==> form.earliest_until_micros is None)
    &&& (form.cause != 4 && form.cause != 5 ==> form.greatest_position is None)
    &&& (form.cause != 6 ==> form.least_position is None)
    &&& (form.cause != 10 ==> form.greatest_retain_seconds is None)
    &&& (form.cause != 13 ==> form.restore_id is None)
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == bytes@))]
fn copied(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= bytes@); }
    out
}

/// Optional diagnostics carry no placement hints or alternate error discriminant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.receipt_position == match *kind {
        Kind::Conflict(ConflictKind::RetryUnverifiable { position }) => Some(position),
        _ => None,
    },
    *kind matches Kind::Conflict(ConflictKind::StagedRestored { position, cap, released_bytes }) ==>
        out.release == Some(Release { position, cap: Some(cap), released_bytes: Some(released_bytes) }),
))]
pub fn kind_form(kind: &Kind) -> KindForm {
    let limit = match kind.limit() {
        Some(limit) => Some(limit_number(limit)),
        None => None,
    };
    let overload = match kind {
        Kind::Busy(BusyKind::Overloaded(dimension)) => Some(overload_number(*dimension)),
        _ => None,
    };
    let move_cause = match kind {
        Kind::Conflict(ConflictKind::PublicationMoved { cause }) => Some(move_cause_number(*cause)),
        _ => None,
    };
    let receipt_position = match kind {
        Kind::Conflict(ConflictKind::RetryUnverifiable { position }) => Some(*position),
        _ => None,
    };
    let release = match kind {
        Kind::Conflict(ConflictKind::PublicationAbandoned { position, released_bytes }) =>
            Some(Release { position: *position, cap: None, released_bytes: Some(*released_bytes) }),
        Kind::Conflict(ConflictKind::StagedErased { position, released_bytes }) =>
            Some(Release { position: *position, cap: None, released_bytes: *released_bytes }),
        Kind::Conflict(ConflictKind::StagedRestored { position, cap, released_bytes }) =>
            Some(Release { position: *position, cap: Some(*cap), released_bytes: Some(*released_bytes) }),
        _ => None,
    };
    let erased_unit = match kind {
        Kind::Conflict(ConflictKind::Erased { unit }) => Some(copied(unit.as_slice())),
        _ => None,
    };
    KindForm { limit, overload, move_cause, receipt_position, release, erased_unit }
}

/// How an error and a refusal say `remedy`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.repeat == (if remedy.cured_as_it_is() { 1i32 } else { 2i32 }),
    no_spare_values(out),
    remedy_told(out) == Some(remedy),
))]
pub fn remedy_form(remedy: Remedy) -> RemedyForm {
    let repeat = match remedy.repeat() {
        Repeat::AsItIs => 1,
        Repeat::WithOtherValues => 2,
    };
    let told = RemedyForm {
        repeat, cause: 0, earliest_until_micros: None, greatest_position: None, least_position: None, greatest_retain_seconds: None,
        restore_id: None,
    };
    match remedy {
        Remedy::PinEndTooEarly { earliest } => RemedyForm { cause: 1, earliest_until_micros: Some(earliest.0), ..told },
        Remedy::PinSettled => RemedyForm { cause: 2, ..told },
        Remedy::PageTokenExpired => RemedyForm { cause: 3, ..told },
        Remedy::CutPastHead { greatest } => RemedyForm { cause: 4, greatest_position: greatest, ..told },
        Remedy::RestorePastHead { greatest } => RemedyForm { cause: 5, greatest_position: Some(greatest), ..told },
        Remedy::CutBeforeFloor { floor } => RemedyForm { cause: 6, least_position: Some(floor), ..told },
        Remedy::LastCommitOutdated => RemedyForm { cause: 7, ..told },
        Remedy::KeyFromFuture => RemedyForm { cause: 8, ..told },
        Remedy::CursorUnusable => RemedyForm { cause: 9, ..told },
        Remedy::RetentionTooLong { greatest_seconds } =>
            RemedyForm { cause: 10, greatest_retain_seconds: Some(greatest_seconds), ..told },
        Remedy::PredecessorMoved => RemedyForm { cause: 11, ..told },
        Remedy::BoundLowered => RemedyForm { cause: 12, ..told },
        Remedy::HoldsOverRestore { restore } => RemedyForm { cause: 13, restore_id: restore, ..told },
    }
}

/// The remedy that an error names. A cause that this node does not know, or one without its value, is no remedy here.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns remedy_told(told)))]
pub fn remedy_told(told: RemedyForm) -> Option<Remedy> {
    match told.cause {
        1 => match told.earliest_until_micros {
            Some(earliest) => Some(Remedy::PinEndTooEarly { earliest: Timestamp(earliest) }),
            None => None,
        },
        2 => Some(Remedy::PinSettled),
        3 => Some(Remedy::PageTokenExpired),
        4 => Some(Remedy::CutPastHead { greatest: told.greatest_position }),
        5 => match told.greatest_position {
            Some(greatest) => Some(Remedy::RestorePastHead { greatest }),
            None => None,
        },
        6 => match told.least_position {
            Some(floor) => Some(Remedy::CutBeforeFloor { floor }),
            None => None,
        },
        7 => Some(Remedy::LastCommitOutdated),
        8 => Some(Remedy::KeyFromFuture),
        9 => Some(Remedy::CursorUnusable),
        10 => match told.greatest_retain_seconds {
            Some(greatest_seconds) => Some(Remedy::RetentionTooLong { greatest_seconds }),
            None => None,
        },
        11 => Some(Remedy::PredecessorMoved),
        12 => Some(Remedy::BoundLowered),
        13 => Some(Remedy::HoldsOverRestore { restore: told.restore_id }),
        _ => None,
    }
}

#[cfg(verus_keep_ghost)]
verus! {

/// Canonical gRPC status code number (1..=16) for each RTDB `Kind`.
pub open spec fn grpc_code_spec(kind: Kind, detail: Option<public::Detail>) -> i32 {
    match kind {
        Kind::Incorrect(_) => 3,
        Kind::Unsupported(_) => 12,
        Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => 5,
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule) => 16,
        Kind::Forbidden(_) => 7,
        Kind::Conflict(ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace) => 9,
        Kind::Conflict(ConflictKind::Conflict) if matches!(detail, Some(public::DUPLICATE | public::CAPACITY_EXCEEDED
            | public::GENERATION_ENDED | public::GENERATION_BELOW_FLOOR | public::RETRY_BIRTH_REBOUND)) => 9,
        Kind::Conflict(_) => 10,
        Kind::Busy(BusyKind::Busy) if matches!(detail, Some(public::ERASE_STAGING_HELD | public::ERASURE_FENCED)) => 9,
        Kind::Busy(BusyKind::Busy) if matches!(detail, Some(public::FENCES_UNENROLLED | public::FENCE_REGISTERS_UNAVAILABLE
            | public::FENCE_REGISTER_BEHIND | public::FENCE_REGISTER_REBUILT | public::FENCE_CENSUS_UNSETTLED | public::NO_BIRTH_POOL)) => 14,
        Kind::Busy(_) => 8,
        Kind::Unavailable(_)
        | Kind::Route(
            RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat,
        ) => 14,
        Kind::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::Equivocated) => 1,
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => 4,
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => 2,
        Kind::Fault(_) => 13,
    }
}

}

/// Canonical gRPC status code number (matching `tonic::Code::from_i32`) for `kind`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == grpc_code_spec(*kind, detail),
    1 <= out <= 16,
))]
pub fn grpc_code_number(kind: &Kind, detail: Option<public::Detail>) -> i32 {
    match kind {
        Kind::Incorrect(_) => 3,
        Kind::Unsupported(_) => 12,
        Kind::NotFound(_) | Kind::Route(RouteRefusal::Gone | RouteRefusal::Moved { .. }) => 5,
        Kind::Forbidden(ForbiddenKind::AuthenticationFailed | ForbiddenKind::NoMatchingRule) => 16,
        Kind::Forbidden(ForbiddenKind::PermissionDenied) => 7,
        Kind::Conflict(ConflictKind::RetryHistoryLost | ConflictKind::RetryAnotherPlace) => 9,
        Kind::Conflict(ConflictKind::Conflict) if matches!(detail, Some(public::DUPLICATE | public::CAPACITY_EXCEEDED
            | public::GENERATION_ENDED | public::GENERATION_BELOW_FLOOR | public::RETRY_BIRTH_REBOUND)) => 9,
        Kind::Conflict(_) => 10,
        Kind::Busy(BusyKind::Busy) if matches!(detail, Some(public::ERASE_STAGING_HELD | public::ERASURE_FENCED)) => 9,
        Kind::Busy(BusyKind::Busy) if matches!(detail, Some(public::FENCES_UNENROLLED | public::FENCE_REGISTERS_UNAVAILABLE
            | public::FENCE_REGISTER_BEHIND | public::FENCE_REGISTER_REBUILT | public::FENCE_CENSUS_UNSETTLED | public::NO_BIRTH_POOL)) => 14,
        Kind::Busy(_) => 8,
        Kind::Unavailable(_)
        | Kind::Route(
            RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing | RouteRefusal::NoWriter | RouteRefusal::NotSeat,
        ) => 14,
        Kind::Interrupted(InterruptedKind::Cancelled | InterruptedKind::Withdrawn | InterruptedKind::Equivocated) => 1,
        Kind::Interrupted(InterruptedKind::DeadlineExceeded) => 4,
        Kind::Interrupted(InterruptedKind::CompletionUnknown) => 2,
        Kind::Fault(_) => 13,
    }
}

/// Converts a non-negative duration's `(secs, nanos)` into protobuf `(seconds, nanos)`, saturating `seconds` at `i64::MAX`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires nanos < 1_000_000_000,
    ensures
        out.0 == if secs <= i64::MAX as u64 { secs as i64 } else { i64::MAX },
        out.1 == nanos as i32,
        0 <= out.0,
        0 <= out.1 < 1_000_000_000,
))]
pub fn duration_to_wire(secs: u64, nanos: u32) -> (i64, i32) {
    let seconds = if secs <= i64::MAX as u64 { secs as i64 } else { i64::MAX };
    (seconds, nanos as i32)
}

/// Validates protobuf `(seconds, nanos)` into a non-negative `(secs, nanos)` pair.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some((s, n)) => seconds >= 0 && 0 <= nanos < 1_000_000_000 && s == seconds as u64 && n == nanos as u32,
        None => seconds < 0 || nanos < 0 || nanos >= 1_000_000_000,
    },
))]
pub fn duration_from_wire(seconds: i64, nanos: i32) -> Option<(u64, u32)> {
    if seconds < 0 || nanos < 0 || nanos >= 1_000_000_000 {
        return None;
    }
    Some((seconds as u64, nanos as u32))
}

/// A restore that hides the head is named by all its bytes, including an all-zero id.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match restore {
        None => out is None,
        Some(id) => out matches Some(bytes) && bytes@ == id@,
    },
))]
pub(super) fn restore_field(restore: Option<[u8; 32]>) -> Option<Vec<u8>> {
    match restore {
        None => None,
        Some(id) => Some(copied(id.as_slice())),
    }
}

/// Decodes an optional 32-byte digest: `None` stays `Some(None)`, an exact 32-byte slice becomes `Some(Some(arr))`,
/// and any other length is refused as `None`.
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match bytes {
        None => out == Some(None),
        Some(slice) => if slice@.len() == 32 {
            out matches Some(Some(arr)) && arr@ == slice@
        } else {
            out is None
        },
    },
))]
pub fn optional_exact32(bytes: Option<&[u8]>) -> Option<Option<[u8; 32]>> {
    match bytes {
        None => Some(None),
        Some(slice) => {
            if slice.len() != 32 {
                return None;
            }
            let mut arr = [0u8; 32];
            let mut i = 0usize;
            #[cfg_attr(verus_keep_ghost, verus_spec(
                invariant
                    i <= 32,
                    slice@.len() == 32,
                    forall|j: int| 0 <= j < i ==> arr@[j] == slice@[j],
                decreases 32 - i,
            ))]
            while i < 32 {
                arr[i] = slice[i];
                i += 1;
            }
            #[cfg(verus_keep_ghost)]
            proof! { assert(arr@ =~= slice@); }
            Some(Some(arr))
        }
    }
}

/// Whether a decoded anomaly whose default effect is `native_effect` must be marked `prior_use_unknown` from `wire_effect`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (native_effect is NotApplied && wire_effect != Some(1i32)),
))]
pub fn marks_prior_use_unknown(native_effect: OutcomeEffect, wire_effect: Option<i32>) -> bool {
    let told = effect_told(wire_effect);
    match (native_effect, told) {
        (OutcomeEffect::NotApplied, OutcomeEffect::MayHaveApplied) => true,
        _ => false,
    }
}

/// Whether `kind` admits a rejected grant root diagnostic on the wire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (*kind matches Kind::Forbidden(ForbiddenKind::PermissionDenied)
        || *kind matches Kind::Forbidden(ForbiddenKind::AuthenticationFailed)),
))]
pub fn admits_rejected_grant_root(kind: &Kind) -> bool {
    match kind {
        Kind::Forbidden(ForbiddenKind::PermissionDenied | ForbiddenKind::AuthenticationFailed) => true,
        _ => false,
    }
}

/// A current version or pool qualifies a rejection only when its id and rejected version travel together.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (id is Some && version is Some &&
        (*kind matches Kind::Forbidden(ForbiddenKind::PermissionDenied)
            || *kind matches Kind::Forbidden(ForbiddenKind::AuthenticationFailed))),
    out matches Some((name, rejected, latest, origin)) ==>
        id == Some(name) && version == Some(rejected) && current == latest && pool == origin,
))]
pub(super) fn rejected_root<T>(
    kind: &Kind, id: Option<T>, version: Option<u64>, current: Option<u64>, pool: Option<T>,
) -> Option<(T, u64, Option<u64>, Option<T>)> {
    match (admits_rejected_grant_root(kind), id, version) {
        (true, Some(name), Some(rejected)) => Some((name, rejected, current, pool)),
        _ => None,
    }
}
