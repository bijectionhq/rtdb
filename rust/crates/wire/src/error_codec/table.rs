//! What each number of a refusal on the wire means, in both directions: the kind of an error, its effect, its limit, the
//! overloaded dimension, the stock, the cause of a move and the remedy.
//!
//! The public code registry refines plain rows while this table determines their behavioral kind.
//! Unknown numbers have no row.
//! `verification/verus/error_table` mounts this file.

#![allow(unexpected_cfgs)]
// The prover reads a match, and no combinator of Option.
#![allow(clippy::manual_map)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::error::{
    public,
    BusyKind, ConflictKind, FaultKind, ForbiddenKind, IncorrectKind, InterruptedKind, Kind, LimitKind, NotFoundKind, OutcomeEffect,
    Overload, PublicationMoveCause, Remedy, Repeat, ReservationStock, ReservationStockExhaustion, RouteRefusal, UnavailableKind,
    UnsupportedKind,
};
use rtdb_value::timestamp::Timestamp;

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
        LimitKind::RowDeadlines => 11,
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
        11 => Some(LimitKind::RowDeadlines),
        12 => Some(LimitKind::PinRead),
        13 => Some(LimitKind::PinDurable),
        14 => Some(LimitKind::PinSystem),
        15 => Some(LimitKind::PinAccount),
        16 => Some(LimitKind::RecordSize),
        17 => Some(LimitKind::SeriesBytes),
        _ => None,
    }
}

/// The number of `rtdb.data.v1.Refusal.LimitKind` that names `limit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures refused_limit_of(out) == Some(limit)))]
pub fn refused_limit_number(limit: LimitKind) -> i32 {
    match limit {
        LimitKind::RowDeadlines => 2,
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
        2 => Some(LimitKind::RowDeadlines),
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

/// The number that names `stock` in an error and in a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures stock_of(out) == Some(stock)))]
pub fn stock_number(stock: ReservationStock) -> i32 {
    match stock {
        ReservationStock::Count => 1,
        ReservationStock::LeaseTime => 2,
    }
}

/// `None` for no number and for one that this build does not know.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns stock_of(number)))]
pub fn stock_of(number: i32) -> Option<ReservationStock> {
    match number {
        1 => Some(ReservationStock::Count),
        2 => Some(ReservationStock::LeaseTime),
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

/// What the number of an error's kind says: the kind, or which detail names the rest of it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Row {
    Plain(Kind),
    Limit,
    Overload,
    Stock,
    MoveCause,
    Receipt,
    Abandoned,
    StagedErased,
    StagedRestored,
    Unit,
    Moved,
    NotHere,
    /// No kind, or one that this build does not know.
    Unknown,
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

/// Where the route of an error points.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RouteForm {
    Gone,
    Moved { pool: String, route_generation: u64 },
    /// An empty redirect names no node.
    NotHere { redirect: String },
    WriterClosing,
    NoWriter,
    NotSeat,
}

/// The fields of an error that say its kind.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct KindForm {
    pub number: i32,
    pub limit: Option<i32>,
    pub overload: Option<i32>,
    pub stock: Option<i32>,
    pub move_cause: Option<i32>,
    pub receipt_position: Option<u64>,
    pub release: Option<Release>,
    pub erased_unit: Option<Vec<u8>>,
    pub route: Option<RouteForm>,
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

/// `row` is the row of `kind`.
pub open spec fn names(row: Row, kind: Kind) -> bool {
    match row {
        Row::Plain(plain) => plain == kind,
        Row::Limit => kind matches Kind::Incorrect(leaf) && leaf is LimitExceeded,
        Row::Overload => kind matches Kind::Busy(leaf) && leaf is Overloaded,
        Row::Stock => kind matches Kind::Conflict(leaf) && leaf is ReservationStockExhausted,
        Row::MoveCause => kind matches Kind::Conflict(leaf) && leaf is PublicationMoved,
        Row::Receipt => kind matches Kind::Conflict(leaf) && leaf is RetryUnverifiable,
        Row::Abandoned => kind matches Kind::Conflict(leaf) && leaf is PublicationAbandoned,
        Row::StagedErased => kind matches Kind::Conflict(leaf) && leaf is StagedErased,
        Row::StagedRestored => kind matches Kind::Conflict(leaf) && leaf is StagedRestored,
        Row::Unit => kind matches Kind::Conflict(leaf) && leaf is Erased,
        Row::Moved => kind matches Kind::Route(leaf) && leaf is Moved,
        Row::NotHere => kind matches Kind::Route(leaf) && leaf is NotHere,
        Row::Unknown => false,
    }
}

/// Both are one kind, where a list or a text is compared by its items.
pub open spec fn one_kind(left: Kind, right: Kind) -> bool {
    match (left, right) {
        (Kind::Conflict(ConflictKind::Erased { unit: a }), Kind::Conflict(ConflictKind::Erased { unit: b })) => a@ == b@,
        (Kind::Route(RouteRefusal::Moved { pool: a, generation: m }), Kind::Route(RouteRefusal::Moved { pool: b, generation: n })) =>
            a@ == b@ && m == n,
        (Kind::Route(RouteRefusal::NotHere { redirect: Some(a) }), Kind::Route(RouteRefusal::NotHere { redirect: Some(b) })) =>
            a@ == b@,
        _ => left == right,
    }
}

/// The values of a kind that a node can have found: a position of the log, bytes that were released, a named node.
pub open spec fn tellable(kind: Kind) -> bool {
    match kind {
        Kind::Conflict(ConflictKind::RetryUnverifiable { position }) => position > 0,
        Kind::Conflict(ConflictKind::PublicationAbandoned { position, released_bytes }) => position > 0 && released_bytes > 0,
        Kind::Conflict(ConflictKind::StagedErased { position, released_bytes }) => position > 0 && released_bytes != Some(0u64),
        Kind::Conflict(ConflictKind::StagedRestored { position, cap, released_bytes }) => cap < position && released_bytes > 0,
        Kind::Route(RouteRefusal::Moved { pool, .. }) => pool@.len() > 0,
        Kind::Route(RouteRefusal::NotHere { redirect: Some(node) }) => node@.len() > 0,
        _ => true,
    }
}

impl KindForm {
    /// The fields say `kind`, with every value of it.
    pub open spec fn says(self, kind: Kind) -> bool {
        &&& names(row_of(self.number), kind)
        &&& match kind {
            Kind::Incorrect(IncorrectKind::LimitExceeded(limit)) => self.limit matches Some(number) && limit_of(number) == Some(limit),
            Kind::Busy(BusyKind::Overloaded(dimension)) => self.overload matches Some(number) && overload_of(number) == Some(dimension),
            Kind::Conflict(ConflictKind::ReservationStockExhausted(exhausted)) => self.stock matches Some(number) && stock_of(number) == Some(exhausted.stock),
            Kind::Conflict(ConflictKind::PublicationMoved { cause }) => self.move_cause matches Some(number) && move_cause_of(number) == Some(cause),
            Kind::Conflict(ConflictKind::RetryUnverifiable { position }) => self.receipt_position == Some(position),
            Kind::Conflict(ConflictKind::PublicationAbandoned { position, released_bytes }) =>
                self.release == Some(Release { position, cap: None, released_bytes: Some(released_bytes) }),
            Kind::Conflict(ConflictKind::StagedErased { position, released_bytes }) =>
                self.release == Some(Release { position, cap: None, released_bytes }),
            Kind::Conflict(ConflictKind::StagedRestored { position, cap, released_bytes }) =>
                self.release == Some(Release { position, cap: Some(cap), released_bytes: Some(released_bytes) }),
            Kind::Conflict(ConflictKind::Erased { unit }) => self.erased_unit matches Some(told) && told@ == unit@,
            Kind::Route(RouteRefusal::Moved { pool, generation }) =>
                self.route matches Some(RouteForm::Moved { pool: told, route_generation }) && told@ == pool@ && route_generation == generation,
            Kind::Route(RouteRefusal::NotHere { redirect }) =>
                self.route matches Some(RouteForm::NotHere { redirect: told }) && match redirect {
                    Some(node) => told@ == node@,
                    None => told@.len() == 0,
                },
            _ => true,
        }
    }
}

}

/// The number of `rtdb.error.v1.ErrorKind` for `kind`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures names(row_of(out), *kind)))]
pub fn kind_number(kind: &Kind) -> i32 {
    match kind {
        Kind::Incorrect(leaf) => match leaf {
            IncorrectKind::Invalid => 1,
            IncorrectKind::NumericValueOutOfRange => 4,
            IncorrectKind::LimitExceeded(_) => 12,
            IncorrectKind::RowPageUnbounded => 204,
        },
        Kind::NotFound(leaf) => match leaf {
            NotFoundKind::NotFound => 14,
            NotFoundKind::Database => 15,
            NotFoundKind::KeyExpired => 54,
            NotFoundKind::NotRetained => 194,
        },
        Kind::Unsupported(leaf) => match leaf {
            UnsupportedKind::Unsupported => 13,
            UnsupportedKind::BehindSchema => 95,
        },
        Kind::Forbidden(leaf) => match leaf {
            ForbiddenKind::PermissionDenied => 18,
            ForbiddenKind::AuthenticationFailed => 19,
            ForbiddenKind::NoMatchingRule => 20,
        },
        Kind::Conflict(leaf) => match leaf {
            ConflictKind::Conflict => 21,
            ConflictKind::OptimisticConflict => 22,
            ConflictKind::SerializationFailure => 23,
            ConflictKind::RankedContinuationStale => 155,
            ConflictKind::ReadExpired => 26,
            ConflictKind::CutUndone => 30,
            ConflictKind::Fenced => 60,
            ConflictKind::BirthPoolUncovered => 201,
            ConflictKind::Erased { .. } => 94,
            ConflictKind::EraseRetired => 143,
            ConflictKind::IncarnationChanged => 148,
            ConflictKind::ReservationStockExhausted(_) => 140,
            ConflictKind::PublicationMoved { .. } => 133,
            ConflictKind::PublicationAbandoned { .. } => 175,
            ConflictKind::StagedErased { .. } => 176,
            ConflictKind::StagedRestored { .. } => 177,
            ConflictKind::RetryUnverifiable { .. } => 178,
            ConflictKind::RetryHistoryLost => 193,
            ConflictKind::RetryAnotherPlace => 195,
        },
        Kind::Busy(leaf) => match leaf {
            BusyKind::Busy => 31,
            BusyKind::Overloaded(_) => 32,
            BusyKind::ResourceExhausted => 33,
        },
        Kind::Unavailable(leaf) => match leaf {
            UnavailableKind::Unavailable => 36,
            UnavailableKind::VectorUncalibrated => 128,
            UnavailableKind::Stopping => 37,
            UnavailableKind::PeerIo => 38,
            UnavailableKind::TerminalUnsealed => 39,
            UnavailableKind::KeyMissing => 71,
            UnavailableKind::ReplicationDiffers => 203,
        },
        Kind::Interrupted(leaf) => match leaf {
            InterruptedKind::Cancelled => 41,
            InterruptedKind::Withdrawn => 135,
            InterruptedKind::DeadlineExceeded => 42,
            InterruptedKind::CompletionUnknown => 43,
            InterruptedKind::Equivocated => 70,
        },
        Kind::Fault(leaf) => match leaf {
            FaultKind::Internal => 44,
            FaultKind::UnrecordableDecision => 200,
        },
        Kind::Route(leaf) => match leaf {
            RouteRefusal::Gone => 46,
            RouteRefusal::Moved { .. } => 73,
            RouteRefusal::NotHere { .. } => 47,
            RouteRefusal::WriterClosing => 48,
            RouteRefusal::NotSeat => 131,
            RouteRefusal::NoWriter => 49,
        },
    }
}

/// What the number of an error's kind says.
#[cfg_attr(verus_keep_ghost, verus_verify(dual_spec, open), verus_spec(returns row_of(number)))]
pub fn row_of(number: i32) -> Row {
    match number {
        1 => Row::Plain(Kind::Incorrect(IncorrectKind::Invalid)),
        2 | 3 | 5 | 7 | 8 | 9 | 10 | 11 | 51 | 52 | 53 | 74 | 75 | 126 | 127 | 144 | 167 | 173 | 174 | 179 | 180 | 183 | 185 | 186 => Row::Plain(Kind::Incorrect(IncorrectKind::Invalid)),
        4 => Row::Plain(Kind::Incorrect(IncorrectKind::NumericValueOutOfRange)),
        // No node writes 6 any more. The grammar rejected a text, which is an invalid request.
        6 => Row::Plain(Kind::Incorrect(IncorrectKind::Invalid)),
        12 => Row::Limit,
        13 => Row::Plain(Kind::Unsupported(UnsupportedKind::Unsupported)),
        14 => Row::Plain(Kind::NotFound(NotFoundKind::NotFound)),
        15 => Row::Plain(Kind::NotFound(NotFoundKind::Database)),
        16 | 17 | 55 | 56 | 57 | 76 | 184 | 191 => Row::Plain(Kind::NotFound(NotFoundKind::NotFound)),
        18 => Row::Plain(Kind::Forbidden(ForbiddenKind::PermissionDenied)),
        19 => Row::Plain(Kind::Forbidden(ForbiddenKind::AuthenticationFailed)),
        20 => Row::Plain(Kind::Forbidden(ForbiddenKind::NoMatchingRule)),
        21 => Row::Plain(Kind::Conflict(ConflictKind::Conflict)),
        22 => Row::Plain(Kind::Conflict(ConflictKind::OptimisticConflict)),
        23 => Row::Plain(Kind::Conflict(ConflictKind::SerializationFailure)),
        24 | 25 | 27 | 28 | 29 | 61 | 62 | 63 | 64 | 65 | 66 | 78 | 79 | 80 | 81 | 82 | 96 | 98 | 102 | 120 | 121 | 122 | 123 | 129 | 132 | 136 | 137 | 142 | 145 | 146 | 149 | 166 | 168 | 181 | 192 | 196 | 197 | 199 => Row::Plain(Kind::Conflict(ConflictKind::Conflict)),
        26 => Row::Plain(Kind::Conflict(ConflictKind::ReadExpired)),
        30 => Row::Plain(Kind::Conflict(ConflictKind::CutUndone)),
        31 => Row::Plain(Kind::Busy(BusyKind::Busy)),
        32 => Row::Overload,
        33 => Row::Plain(Kind::Busy(BusyKind::ResourceExhausted)),
        34 | 35 | 83 | 84 | 85 | 86 | 87 | 134 | 138 | 139 | 147 | 150 | 151 | 152 | 154 | 157 | 190 | 202 => Row::Plain(Kind::Busy(BusyKind::Busy)),
        36 => Row::Plain(Kind::Unavailable(UnavailableKind::Unavailable)),
        37 => Row::Plain(Kind::Unavailable(UnavailableKind::Stopping)),
        38 => Row::Plain(Kind::Unavailable(UnavailableKind::PeerIo)),
        39 => Row::Plain(Kind::Unavailable(UnavailableKind::TerminalUnsealed)),
        40 | 72 | 88 | 89 => Row::Plain(Kind::Unavailable(UnavailableKind::Unavailable)),
        41 => Row::Plain(Kind::Interrupted(InterruptedKind::Cancelled)),
        42 => Row::Plain(Kind::Interrupted(InterruptedKind::DeadlineExceeded)),
        43 => Row::Plain(Kind::Interrupted(InterruptedKind::CompletionUnknown)),
        44 => Row::Plain(Kind::Fault(FaultKind::Internal)),
        45 | 68 | 69 | 90 | 91 | 92 | 93 => Row::Plain(Kind::Fault(FaultKind::Internal)),
        46 => Row::Plain(Kind::Route(RouteRefusal::Gone)),
        47 => Row::NotHere,
        48 => Row::Plain(Kind::Route(RouteRefusal::WriterClosing)),
        49 => Row::Plain(Kind::Route(RouteRefusal::NoWriter)),
        54 => Row::Plain(Kind::NotFound(NotFoundKind::KeyExpired)),
        58 | 59 | 100 | 124 | 125 | 130 | 153 | 188 | 189 | 198 => Row::Plain(Kind::Forbidden(ForbiddenKind::PermissionDenied)),
        60 => Row::Plain(Kind::Conflict(ConflictKind::Fenced)),
        70 => Row::Plain(Kind::Interrupted(InterruptedKind::Equivocated)),
        71 => Row::Plain(Kind::Unavailable(UnavailableKind::KeyMissing)),
        73 => Row::Moved,
        94 => Row::Unit,
        95 => Row::Plain(Kind::Unsupported(UnsupportedKind::BehindSchema)),
        128 => Row::Plain(Kind::Unavailable(UnavailableKind::VectorUncalibrated)),
        131 => Row::Plain(Kind::Route(RouteRefusal::NotSeat)),
        133 => Row::MoveCause,
        135 => Row::Plain(Kind::Interrupted(InterruptedKind::Withdrawn)),
        140 => Row::Stock,
        143 => Row::Plain(Kind::Conflict(ConflictKind::EraseRetired)),
        148 => Row::Plain(Kind::Conflict(ConflictKind::IncarnationChanged)),
        155 => Row::Plain(Kind::Conflict(ConflictKind::RankedContinuationStale)),
        156 => Row::Plain(Kind::Unsupported(UnsupportedKind::Unsupported)),
        175 => Row::Abandoned,
        176 => Row::StagedErased,
        177 => Row::StagedRestored,
        178 => Row::Receipt,
        193 => Row::Plain(Kind::Conflict(ConflictKind::RetryHistoryLost)),
        194 => Row::Plain(Kind::NotFound(NotFoundKind::NotRetained)),
        195 => Row::Plain(Kind::Conflict(ConflictKind::RetryAnotherPlace)),
        200 => Row::Plain(Kind::Fault(FaultKind::UnrecordableDecision)),
        201 => Row::Plain(Kind::Conflict(ConflictKind::BirthPoolUncovered)),
        203 => Row::Plain(Kind::Unavailable(UnavailableKind::ReplicationDiffers)),
        204 => Row::Plain(Kind::Incorrect(IncorrectKind::RowPageUnbounded)),
        _ => Row::Unknown,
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

/// How an error says `kind`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says(*kind)))]
pub fn kind_form(kind: &Kind) -> KindForm {
    let limit = match kind.limit() {
        Some(limit) => Some(limit_number(limit)),
        None => None,
    };
    let overload = match kind {
        Kind::Busy(BusyKind::Overloaded(dimension)) => Some(overload_number(*dimension)),
        _ => None,
    };
    let stock = match kind {
        Kind::Conflict(ConflictKind::ReservationStockExhausted(exhausted)) => Some(stock_number(exhausted.stock)),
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
    let route = match kind {
        Kind::Route(route) => Some(route_form(route)),
        _ => None,
    };
    KindForm { number: kind_number(kind), limit, overload, stock, move_cause, receipt_position, release, erased_unit, route }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    *route matches RouteRefusal::Moved { pool, generation } ==>
        (out matches RouteForm::Moved { pool: told, route_generation } && told@ == pool@ && route_generation == generation),
    *route matches RouteRefusal::NotHere { redirect } ==> (out matches RouteForm::NotHere { redirect: told } && match redirect {
        Some(node) => told@ == node@,
        None => told@.len() == 0,
    }),
))]
fn route_form(route: &RouteRefusal) -> RouteForm {
    match route {
        RouteRefusal::Gone => RouteForm::Gone,
        RouteRefusal::Moved { pool, generation } => RouteForm::Moved { pool: pool.clone(), route_generation: *generation },
        RouteRefusal::NotHere { redirect } => match redirect {
            Some(node) => RouteForm::NotHere { redirect: node.clone() },
            None => RouteForm::NotHere { redirect: String::new() },
        },
        RouteRefusal::WriterClosing => RouteForm::WriterClosing,
        RouteRefusal::NoWriter => RouteForm::NoWriter,
        RouteRefusal::NotSeat => RouteForm::NotSeat,
    }
}

/// The kind that an error says. `None` for no kind, for one that this build does not know, and for one without the value
/// that belongs to it, or with a value that no node can have found.
///
/// An overload whose dimension is missing or unknown is a plain Busy, and a refusal that names no other node redirects
/// nowhere: neither says that a write was made.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|kind: Kind| #[trigger] form.says(kind) && tellable(kind) ==> (out matches Some(read) && one_kind(read, kind)),
    out matches Some(kind) ==> tellable(kind),
    out matches Some(kind) ==> {
        ||| form.says(kind)
        ||| row_of(form.number) is Overload && kind == Kind::Busy(BusyKind::Busy)
        ||| row_of(form.number) is NotHere && kind == Kind::Route(RouteRefusal::NotHere { redirect: None })
    },
))]
pub fn kind_of(form: KindForm) -> Option<Kind> {
    let KindForm { number, limit, overload, stock, move_cause, receipt_position, release, erased_unit, route } = form;
    match row_of(number) {
        Row::Plain(kind) => Some(kind),
        Row::Limit => Some(Kind::Incorrect(IncorrectKind::LimitExceeded(limit_of(limit?)?))),
        Row::Overload => match overload {
            Some(number) => match overload_of(number) {
                Some(dimension) => Some(Kind::Busy(BusyKind::Overloaded(dimension))),
                None => Some(Kind::Busy(BusyKind::Busy)),
            },
            None => Some(Kind::Busy(BusyKind::Busy)),
        },
        Row::Stock => {
            let stock = stock_of(stock?)?;
            Some(Kind::Conflict(ConflictKind::ReservationStockExhausted(ReservationStockExhaustion { stock })))
        }
        Row::MoveCause => {
            let cause = move_cause_of(move_cause?)?;
            Some(Kind::Conflict(ConflictKind::PublicationMoved { cause }))
        }
        Row::Receipt => {
            let position = receipt_position?;
            if position == 0 { return None; }
            Some(Kind::Conflict(ConflictKind::RetryUnverifiable { position }))
        }
        Row::Abandoned => {
            let Release { position, cap, released_bytes } = release?;
            let released_bytes = released_bytes?;
            if let Some(_) = cap { return None; }
            if position == 0 || released_bytes == 0 { return None; }
            Some(Kind::Conflict(ConflictKind::PublicationAbandoned { position, released_bytes }))
        }
        Row::StagedErased => {
            let Release { position, cap, released_bytes } = release?;
            if let Some(_) = cap { return None; }
            if let Some(0) = released_bytes { return None; }
            if position == 0 { return None; }
            Some(Kind::Conflict(ConflictKind::StagedErased { position, released_bytes }))
        }
        Row::StagedRestored => {
            let Release { position, cap, released_bytes } = release?;
            let cap = cap?;
            let released_bytes = released_bytes?;
            if cap >= position || released_bytes == 0 { return None; }
            Some(Kind::Conflict(ConflictKind::StagedRestored { position, cap, released_bytes }))
        }
        Row::Unit => Some(Kind::Conflict(ConflictKind::Erased { unit: erased_unit? })),
        Row::Moved => match route {
            Some(RouteForm::Moved { pool, route_generation }) => {
                if pool.is_empty() { return None; }
                Some(Kind::Route(RouteRefusal::Moved { pool, generation: route_generation }))
            }
            _ => None,
        },
        Row::NotHere => match route {
            Some(RouteForm::NotHere { redirect }) =>
                if redirect.is_empty() { Some(Kind::Route(RouteRefusal::NotHere { redirect: None })) }
                else { Some(Kind::Route(RouteRefusal::NotHere { redirect: Some(redirect) })) },
            _ => Some(Kind::Route(RouteRefusal::NotHere { redirect: None })),
        },
        Row::Unknown => None,
    }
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
        Kind::Conflict(ConflictKind::ReservationStockExhausted(_)) => 8,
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
        Kind::Conflict(ConflictKind::ReservationStockExhausted(_)) => 8,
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

/// Decodes `form` into a `Kind`; an unreadable kind falls back to `FaultKind::Internal`, which never says NotApplied.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    forall|kind: Kind| #[trigger] form.says(kind) && tellable(kind) ==> one_kind(out, kind),
    tellable(out),
    {
        ||| form.says(out)
        ||| row_of(form.number) is Overload && out == Kind::Busy(BusyKind::Busy)
        ||| row_of(form.number) is NotHere && out == Kind::Route(RouteRefusal::NotHere { redirect: None })
        ||| out == Kind::Fault(FaultKind::Internal)
    },
))]
pub fn decoded_kind(form: KindForm) -> Kind {
    match kind_of(form) {
        Some(kind) => kind,
        None => Kind::Fault(FaultKind::Internal),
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
