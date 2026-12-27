// Service-side explanations are local values. Only caller actions and decision evidence cross the RPC boundary.
use rtdb_wire::{error::v1::{ErrorKind, KeyState}, error_codec::encode_anomaly};
use refusal::Evidence;

// These are service-local facts. They have no protobuf field numbers or codecs.
macro_rules! facts {
    ($($name:ident { $($field:ident: $ty:ty),* })*) => {
        $(
            #[derive(Clone, Debug, Default, PartialEq)]
            pub struct $name { $(pub $field: $ty,)* }
        )*
    };
}

facts! {
    Busy { code: String, class: i32 }
    Fenced { epoch: Option<u64> }
    BackupErased { erase_at: u64 }
    CertificateRequired { cut: Option<Cut> }
    CutRetired { cut: Option<Cut> }
    CutUnsealable { cut: Option<Cut>, inherited_through: Option<u64> }
    ErasureIssuedByAncestor { issuer_database_id: Option<prost::bytes::Bytes> }
    HeadMoved { head: Option<Cut>, head_version: u64, held: Option<SuspensionIdentity> }
    LogRegressed { head: Option<Cut> }
    NameTaken { name: String }
    NotForkedAt { fork_cut: Option<Cut> }
    OutOfWindow { latest_until_micros: Option<i64>, earliest_until_micros: Option<i64> }
    Overloaded { dimension: i32 }
    RetryUnverifiable { position: u64 }
    SealUnavailable { cut: Option<Cut> }
    Suspended { scope: Option<ServingScope>, fence_cut: Option<Cut> }
    Terminal { successor_database_id: prost::bytes::Bytes, r#final: Option<Cut> }
    Unsupported { feature: String }
    VectorUncalibrated { expected_calibration_bound: Option<f64> }
    VectorWork { expected_calibration_bound: Option<f64> }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Moved { pub pool: String, pub route_generation: u64 }
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Redirect { pub node: Option<String>, pub addr: Option<String> }
#[derive(Clone, Debug, Default, PartialEq)]
pub struct NotResident { pub hint: Option<Redirect> }
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WriterEpochStale { pub current_scope: Option<ServingScope> }
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PoolNotEmpty {
    pub kind: Option<i32>,
    pub database_id: Option<prost::bytes::Bytes>,
    pub next_at_micros: Option<i64>,
    pub draining: Option<bool>,
}
pub mod pool_not_empty {
    #[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
    #[repr(i32)]
    pub enum Kind { Unspecified = 0, Route = 1, Attach = 2, Timer = 3, Segments = 4 }
}

// Evidence is a projection. Never encode a route destination, writer epoch or pool inventory.
macro_rules! causes {
    (evidence { $($fact:ident : $payload:ident),* }
     local { $($local:ident : $ty:ty),* }
     plain { $($plain:ident),* }) => {
        #[derive(Clone, Debug, PartialEq)]
        pub enum Reason {
            $($fact(refusal::$payload),)*
            $($local($ty),)*
            $($plain(Empty),)*
            ClockExhausted(Empty),
        }

        impl Reason {
            fn evidence(self) -> Option<Evidence> {
                match self {
                    $(Self::$fact(value) => Some(Evidence::$fact(value)),)*
                    Self::ClockExhausted(value) => Some(Evidence::ClockExhausted(value)),
                    $(Self::$local(_) |)* $(Self::$plain(_))|* => None,
                }
            }

            fn witnessed(evidence: Evidence) -> Self {
                match evidence {
                    $(Evidence::$fact(value) => Self::$fact(value),)*
                    Evidence::ClockExhausted(value) => Self::ClockExhausted(value),
                }
            }
        }
    };
}

causes! {
    evidence {
        Conflict: Conflict, VersionMismatch: VersionMismatch, BasisRetired: BasisRetired,
        CursorExpired: CursorExpired, AssertFailed: AssertFailed, InvalidReadWitness: InvalidReadWitness,
        CounterBound: CounterBound, Duplicate: Duplicate, CapacityExceeded: CapacityExceeded,
        OutsideWindow: OutsideWindow, Erased: Erased,
        IndexBuilding: IndexBuilding, InvalidMutation: InvalidMutation, InvalidPredicate: InvalidPredicateDetail,
        InvalidRequest: InvalidRequest, LimitExceeded: LimitExceeded, UnknownTable: UnknownTable,
        IncompatibleDefinition: IncompatibleDefinition, NotAfterPredecessor: NotAfterPredecessor,
        BasisAfterPredecessor: BasisAfterPredecessor, CounterType: CounterType, ZeroVector: ZeroVector,
        Expired: Expired, Undone: Undone, Unauthorized: Unauthorized, Gone: Gone
    }
    local {
        HistoryTruncated: Cut, Moved: Moved, Redirect: Redirect, NotResident: NotResident,
        WriterEpochStale: WriterEpochStale, PoolNotEmpty: PoolNotEmpty, Busy: Busy,
        CertificateRequired: CertificateRequired, BackupErased: BackupErased,
        CutRetired: CutRetired, CutUnsealable: CutUnsealable,
        ErasureIssuedByAncestor: ErasureIssuedByAncestor, Fenced: Fenced,
        HeadMoved: HeadMoved, LogRegressed: LogRegressed, NameTaken: NameTaken,
        NotForkedAt: NotForkedAt, OutOfWindow: OutOfWindow, Overloaded: Overloaded,
        RetryUnverifiable: RetryUnverifiable, SealUnavailable: SealUnavailable,
        Suspended: Suspended, Terminal: Terminal, Unsupported: Unsupported,
        VectorUncalibrated: VectorUncalibrated, VectorWork: VectorWork
    }
    plain {
        AppendEnvelopeExceeded, BirthEndedUnborn, BirthPoolUncovered, Cancelled, ConfigurationDrift,
        ConstraintAboveWriter, DatabaseIdTaken, EraseRetired, EraseStagingHeld, ErasedAggregateField,
        ErasureBehind, ErasureFenced, FeedPinLapsed, FenceEnrolledCellMove, Forbidden, ForkIdSpent,
        FounderAuthorityIntegrity, FounderUndeclared, FusionImageConflict, GenerationEnded,
        GrantRootRotationNotAuthorized, IncarnationChanged, IncompleteHistory, Internal, KeyConflict,
        KeyExpired, KeyMissing, LeadsTooFar, LifecycleCapabilityRequired, MemberIpv4, NoBirthPool,
        NoDecision, NoStableActor, NotAFounder, NotErasable, NotSeat, NotWriter, PinConflict, PoolClosed,
        ProtectedRowUnreadable, PublicationWrongDatabase, RankedContinuationStale, ReadOvertaken,
        ReplicationDiffers, ReservationDisabled, RestoreGivenUp, RetryAnotherPlace, RetryBirthRebound,
        RetryHistoryLost, RowPageUnbounded, SpanBusy, StagingExhausted, Unavailable, Unindexed,
        UnitErasedSinceDecision, GenerationBelowFloor, UnrecordableDecision, Withdrawn, Withheld, WriterQuarantined
    }
}

impl Reason {
    fn class(&self) -> ErrorKind {
        use ErrorKind as Class;
        match self {
            Self::AssertFailed(_) | Self::InvalidReadWitness(_) | Self::VersionMismatch(_) => Class::GuardFailed,
            Self::Duplicate(_) => Class::UniqueViolation,
            Self::CounterBound(_) | Self::CapacityExceeded(_) => Class::CounterBound,
            Self::CursorExpired(_) | Self::FeedPinLapsed(_) | Self::RankedContinuationStale(_) => Class::CursorExpired,
            Self::Unauthorized(_) | Self::Forbidden(_) | Self::BirthPoolUncovered(_) | Self::ProtectedRowUnreadable(_) |
            Self::ConstraintAboveWriter(_) | Self::LifecycleCapabilityRequired(_) | Self::GrantRootRotationNotAuthorized(_) |
            Self::NoStableActor(_) | Self::ConfigurationDrift(_) | Self::FenceEnrolledCellMove(_) => Class::Unauthorized,
            Self::Gone(_) | Self::Terminal(_) | Self::UnknownTable(_) | Self::FounderUndeclared(_) => Class::NotFound,
            Self::NameTaken(_) | Self::DatabaseIdTaken(_) => Class::AlreadyExists,
            Self::AppendEnvelopeExceeded(_) | Self::LimitExceeded(_) | Self::VectorWork(_) | Self::RowPageUnbounded(_) => Class::LimitExceeded,
            Self::InvalidRequest(_) | Self::InvalidMutation(_) | Self::InvalidPredicate(_) | Self::CounterType(_) |
            Self::ZeroVector(_) | Self::Unsupported(_) | Self::NotErasable(_) | Self::ErasedAggregateField(_) |
            Self::IncompatibleDefinition(_) | Self::Unindexed(_) | Self::MemberIpv4(_) |
            Self::FounderAuthorityIntegrity(_) | Self::NotAFounder(_) | Self::ReservationDisabled(_) |
            Self::PublicationWrongDatabase(_) | Self::OutOfWindow(_) => Class::InvalidRequest,
            Self::BasisRetired(_) | Self::HistoryTruncated(_) | Self::CutRetired(_) | Self::CutUnsealable(_) |
            Self::IncompleteHistory(_) | Self::GenerationBelowFloor(_) | Self::EraseRetired(_) => Class::RetainedFloorViolated,
            Self::Erased(_) | Self::UnitErasedSinceDecision(_) | Self::ReadOvertaken(_) | Self::BackupErased(_) => Class::Erased,
            Self::Overloaded(_) | Self::SpanBusy(_) | Self::Busy(_) | Self::StagingExhausted(_) | Self::NoBirthPool(_) |
            Self::ErasureBehind(_) | Self::EraseStagingHeld(_) | Self::ErasureFenced(_) => Class::Overloaded,
            Self::NotWriter(_) | Self::NotSeat(_) | Self::Redirect(_) | Self::NotResident(_) | Self::Moved(_) |
            Self::WriterEpochStale(_) | Self::Fenced(_) | Self::Unavailable(_) | Self::ReplicationDiffers(_) |
            Self::Suspended(_) | Self::SealUnavailable(_) | Self::Internal(_) | Self::Cancelled(_) | Self::KeyMissing(_) |
            Self::WriterQuarantined(_) | Self::Withheld(_) | Self::VectorUncalibrated(_) | Self::CertificateRequired(_) |
            Self::UnrecordableDecision(_) | Self::LogRegressed(_) => Class::Unavailable,
            Self::KeyExpired(_) | Self::RetryUnverifiable(_) | Self::RetryHistoryLost(_) | Self::RetryAnotherPlace(_) |
            Self::GenerationEnded(_) => Class::UnknownOutcome,
            Self::Conflict(_) | Self::IncarnationChanged(_) | Self::NotAfterPredecessor(_) | Self::LeadsTooFar(_) |
            Self::ClockExhausted(_) | Self::BasisAfterPredecessor(_) | Self::KeyConflict(_) | Self::OutsideWindow(_) |
            Self::Expired(_) | Self::PinConflict(_) | Self::HeadMoved(_) | Self::IndexBuilding(_) | Self::Undone(_) |
            Self::NoDecision(_) | Self::NotForkedAt(_) | Self::PoolNotEmpty(_) | Self::PoolClosed(_) |
            Self::ErasureIssuedByAncestor(_) | Self::FusionImageConflict(_) | Self::RetryBirthRebound(_) |
            Self::ForkIdSpent(_) | Self::RestoreGivenUp(_) | Self::BirthEndedUnborn(_) | Self::Withdrawn(_) => Class::Conflict,
        }
    }
}

impl Refusal {
    pub fn from_reason(reason: Reason, effect: i32) -> Self {
        let mut error = encode_anomaly(&crate::status::anomaly_of_reason(&reason));
        error.kind = reason.class().into();
        error.fork_id_spent = matches!(reason, Reason::ForkIdSpent(_));
        if let Some(diagnostics) = &mut error.diagnostics { diagnostics.effect = effect; }
        Self { error: Some(error), evidence: reason.evidence(), effect, ..Default::default() }
    }

    pub fn mark_effect(&mut self, effect: refusal::Effect) {
        self.effect = effect.into();
        if let Some(diagnostics) = self.error.as_mut().and_then(|error| error.diagnostics.as_mut()) {
            diagnostics.effect = self.effect;
        }
    }

    pub fn reason(&self) -> Option<Reason> {
        let error = self.error.as_ref()?;
        if error.diagnostics.as_ref()?.effect != self.effect { return None; }
        let class = ErrorKind::try_from(error.kind).ok()?;
        if let Some(evidence) = &self.evidence {
            let reason = Reason::witnessed(evidence.clone());
            return (reason.class() == class).then_some(reason);
        }
        let empty = Empty {};
        Some(match (class, error.key_state()) {
            (ErrorKind::Unspecified, _) => return None,
            (ErrorKind::Conflict, KeyState::Occupied) => Reason::KeyConflict(empty),
            (ErrorKind::Conflict, _) if error.fork_id_spent => Reason::ForkIdSpent(empty),
            (ErrorKind::UnknownOutcome, KeyState::Expired) => Reason::KeyExpired(empty),
            (ErrorKind::UnknownOutcome, KeyState::OtherAnchor) => Reason::RetryAnotherPlace(empty),
            (ErrorKind::UnknownOutcome, KeyState::Unverifiable) => Reason::RetryUnverifiable(RetryUnverifiable { position: error.receipt_position? }),
            (ErrorKind::UnknownOutcome, _) => Reason::GenerationEnded(empty),
            (ErrorKind::Unavailable, _) => Reason::Unavailable(empty),
            (ErrorKind::Unauthorized, _) => Reason::Forbidden(empty),
            (ErrorKind::NotFound, _) => Reason::UnknownTable(Default::default()),
            (ErrorKind::AlreadyExists, _) => Reason::NameTaken(Default::default()),
            (ErrorKind::Overloaded, _) => Reason::Overloaded(Overloaded { dimension: error.overload.unwrap_or_default() }),
            (ErrorKind::Erased, _) => Reason::ReadOvertaken(empty),
            (ErrorKind::LimitExceeded, _) => Reason::AppendEnvelopeExceeded(empty),
            (ErrorKind::CursorExpired, _) => Reason::RankedContinuationStale(empty),
            (ErrorKind::RetainedFloorViolated, _) => Reason::IncompleteHistory(empty),
            (ErrorKind::InvalidRequest, _) => match &error.feature {
                Some(feature) => Reason::Unsupported(Unsupported { feature: feature.clone() }),
                None => Reason::InvalidRequest(Default::default()),
            },
            (ErrorKind::Conflict, _) => Reason::Conflict(Default::default()),
            (ErrorKind::GuardFailed | ErrorKind::UniqueViolation | ErrorKind::CounterBound, _) => return None,
        })
    }
}

#[cfg(test)]
mod semantic_error_tests {
    use super::{Empty, Moved, Reason, Refusal, RefusalEffect, WriterEpochStale};
    use rtdb_wire::error::v1::{ErrorKind, KeyState};

    #[test]
    fn placement_is_not_part_of_the_public_decision() {
        for reason in [
            Reason::Moved(Moved { pool: "target".into(), route_generation: 9 }),
            Reason::NotResident(Default::default()),
            Reason::WriterEpochStale(WriterEpochStale::default()),
        ] {
            let reply = Refusal::new(reason, RefusalEffect::MayHaveApplied);
            assert!(reply.evidence.is_none());
            assert_eq!(reply.error.as_ref().unwrap().kind(), ErrorKind::Unavailable);
            assert!(matches!(reply.reason(), Some(Reason::Unavailable(_))));
        }
    }

    #[test]
    fn a_key_conflict_needs_an_occupied_key_and_consistent_effects() {
        let mut reply = Refusal::new(Reason::KeyConflict(Empty {}), RefusalEffect::NotApplied);
        assert_eq!(reply.error.as_ref().unwrap().key_state(), KeyState::Occupied);
        assert!(matches!(reply.reason(), Some(Reason::KeyConflict(_))));
        reply.effect = 2;
        assert!(reply.reason().is_none());
    }
}
