// Service-side explanations are local values. Only caller actions and decision evidence cross the RPC boundary.
use rtdb_wire::{error::v1::{ErrorKind, KeyState}, error_codec::encode_anomaly};
use refusal::Evidence;
pub use causes_w50_step::Cause;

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

// Only the wire has an unspecified class. All other names must match in both directions.
macro_rules! refusal_class {
    ($value:expr, $from:ident => $to:ident $(, $other:pat => $answer:expr)?) => {
        match $value {
            $($other => $answer,)?
            $from::GuardFailed => $to::GuardFailed,
            $from::UniqueViolation => $to::UniqueViolation,
            $from::CounterBound => $to::CounterBound,
            $from::CursorExpired => $to::CursorExpired,
            $from::Unauthorized => $to::Unauthorized,
            $from::NotFound => $to::NotFound,
            $from::AlreadyExists => $to::AlreadyExists,
            $from::LimitExceeded => $to::LimitExceeded,
            $from::InvalidRequest => $to::InvalidRequest,
            $from::RetainedFloorViolated => $to::RetainedFloorViolated,
            $from::Erased => $to::Erased,
            $from::Overloaded => $to::Overloaded,
            $from::Unavailable => $to::Unavailable,
            $from::UnknownOutcome => $to::UnknownOutcome,
            $from::Conflict => $to::Conflict,
        }
    };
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
            /// The exact reason before projection to the coarser public error class.
            pub fn cause_tag(&self) -> Cause {
                match self {
                    $(Self::$fact(_) => Cause::$fact,)*
                    $(Self::$local(_) => Cause::$local,)*
                    $(Self::$plain(_) => Cause::$plain,)*
                    Self::ClockExhausted(_) => Cause::ClockExhausted,
                }
            }

            fn public_fields(&self) -> (ErrorKind, bool) {
                use causes_w50_step::Class;
                let cause = self.cause_tag();
                let spent = causes_w50_step::fork_spent(&cause);
                (refusal_class!(causes_w50_step::classify(cause), Class => ErrorKind), spent)
            }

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
        ErasureBehind, ErasureFenced, FeedPinLapsed, Forbidden, ForkIdSpent,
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

fn retry_reason(reason: causes_w50_step::Retry) -> Reason {
    use causes_w50_step::Retry;
    match reason {
        Retry::KeyConflict => Reason::KeyConflict(Empty {}),
        Retry::ForkIdSpent => Reason::ForkIdSpent(Empty {}),
        Retry::Conflict => Reason::Conflict(Default::default()),
        Retry::KeyExpired => Reason::KeyExpired(Empty {}),
        Retry::RetryAnotherPlace => Reason::RetryAnotherPlace(Empty {}),
        Retry::RetryUnverifiable(position) => Reason::RetryUnverifiable(RetryUnverifiable { position }),
        Retry::GenerationEnded => Reason::GenerationEnded(Empty {}),
    }
}

fn service_reason(reason: causes_w50_step::Service, overload: Option<i32>, busy_code: Option<&str>) -> Reason {
    use causes_w50_step::{Pressure, Service, pressure_step};
    match reason {
        Service::Unavailable => Reason::Unavailable(Empty {}),
        Service::Forbidden => Reason::Forbidden(Empty {}),
        Service::UnknownTable => Reason::UnknownTable(Default::default()),
        Service::NameTaken => Reason::NameTaken(Default::default()),
        Service::Overloaded => match pressure_step(
            overload, busy_code, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::Busy).name(),
            rtdb_value::error::public::SPAN_BUSY.name(),
        ) {
            Pressure::Busy(code) => Reason::Busy(Busy { code: code.to_owned(), class: 0 }),
            Pressure::Overloaded(dimension) => Reason::Overloaded(Overloaded { dimension }),
        },
    }
}

fn request_reason(reason: causes_w50_step::Request, feature: &Option<String>) -> Option<Reason> {
    use causes_w50_step::Request;
    Some(match reason {
        Request::ReadOvertaken => Reason::ReadOvertaken(Empty {}),
        Request::AppendEnvelopeExceeded => Reason::AppendEnvelopeExceeded(Empty {}),
        Request::RankedContinuationStale => Reason::RankedContinuationStale(Empty {}),
        Request::IncompleteHistory => Reason::IncompleteHistory(Empty {}),
        Request::Unsupported => Reason::Unsupported(Unsupported { feature: feature.clone()? }),
        Request::InvalidRequest => Reason::InvalidRequest(Default::default()),
    })
}

pub(crate) fn key_tag(state: KeyState) -> causes_w50_step::Key {
    use causes_w50_step::Key;
    match state {
        KeyState::Unspecified => Key::Unspecified,
        KeyState::Expired => Key::Expired,
        KeyState::OtherAnchor => Key::OtherAnchor,
        KeyState::Unverifiable => Key::Unverifiable,
        KeyState::Occupied => Key::Occupied,
    }
}

fn unwitnessed_reason(class: causes_w50_step::Class, error: &rtdb_wire::error::v1::Error) -> Option<Reason> {
    use causes_w50_step::Fallback;
    if error.birth_ended_unborn {
        return rtdb_wire::error_codec::table::ended_birth(error.kind, error.key_state, error.fork_id_spent, true)
            .then_some(Reason::BirthEndedUnborn(Empty {}));
    }
    let key = key_tag(error.key_state());
    match causes_w50_step::fallback(class, key, error.fork_id_spent, error.receipt_position, error.feature.is_some())? {
        Fallback::Retry(reason) => Some(retry_reason(reason)),
        Fallback::Service(reason) => Some(service_reason(reason, error.overload, error.busy_code.as_deref())),
        Fallback::Request(reason) => request_reason(reason, &error.feature),
    }
}

impl Refusal {
    pub fn from_reason(reason: Reason, effect: i32) -> Self {
        let mut error = encode_anomaly(&crate::status::anomaly_of_reason(&reason));
        let (class, spent) = reason.public_fields();
        error.kind = class.into();
        error.fork_id_spent = spent;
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
        use causes_w50_step::{Class, ReasonSource};
        let error = self.error.as_ref()?;
        let diagnostic = error.diagnostics.as_ref()?.effect;
        let kind = ErrorKind::try_from(error.kind).ok()?;
        let class = refusal_class!(kind, ErrorKind => Class, ErrorKind::Unspecified => return None);
        let witness = self.evidence.clone().map(|evidence| {
            let reason = Reason::witnessed(evidence);
            (reason.cause_tag(), reason)
        });
        match causes_w50_step::reason_step(self.effect, diagnostic, class, witness)? {
            ReasonSource::Witness(reason) => Some(reason),
            ReasonSource::Bare(class) => unwitnessed_reason(class, error),
        }
    }
}

#[cfg(test)]
mod semantic_error_tests {
    use super::{Empty, Moved, Reason, Refusal, RefusalEffect, WriterEpochStale};
    use rtdb_wire::error::v1::{ErrorKind, KeyState};

    #[test]
    fn a_producer_code_only_refines_an_overload_without_a_dimension() {
        use super::{Busy, Overloaded, causes_w50_step::Service, service_reason};
        use rtdb_value::error::{BusyKind, Kind, public};

        let report = |dimension, code| service_reason(Service::Overloaded, dimension, code);
        let overloaded = |dimension| Reason::Overloaded(Overloaded { dimension });
        for code in [None, Some(""), Some(Kind::Busy(BusyKind::Busy).name()), Some(public::SPAN_BUSY.name())] {
            assert_eq!(report(None, code), overloaded(0));
        }
        let producer = "producer/backpressure";
        assert_eq!(report(None, Some(producer)), Reason::Busy(Busy { code: producer.to_owned(), class: 0 }));
        for dimension in [i32::MIN, 0, i32::MAX] {
            assert_eq!(report(Some(dimension), Some(producer)), overloaded(dimension));
        }
    }

    #[test]
    fn conflicting_evidence_never_falls_back_to_the_bare_class() {
        let mut reply = Refusal::new(Reason::Duplicate(Default::default()), RefusalEffect::NotApplied);
        assert!(matches!(reply.reason(), Some(Reason::Duplicate(_))));
        reply.error.as_mut().unwrap().kind = ErrorKind::Unavailable.into();
        assert!(reply.reason().is_none());
        reply.evidence = None;
        assert!(matches!(reply.reason(), Some(Reason::Unavailable(_))));
        reply.error.as_mut().unwrap().kind = ErrorKind::UniqueViolation.into();
        assert!(reply.reason().is_none());
    }

    #[test]
    fn only_a_consistent_birth_refusal_identifies_an_unborn_reservation() {
        let mut reply = Refusal::new(Reason::BirthEndedUnborn(Empty {}), RefusalEffect::MayHaveApplied);
        assert!(matches!(reply.reason(), Some(Reason::BirthEndedUnborn(_))));
        reply.error.as_mut().unwrap().fork_id_spent = true;
        assert!(reply.reason().is_none());
        reply.error.as_mut().unwrap().fork_id_spent = false;
        reply.error.as_mut().unwrap().kind = ErrorKind::Unauthorized.into();
        assert!(reply.reason().is_none());
    }

    #[test]
    fn occupied_precedes_spent() {
        let mut reply = Refusal::new(Reason::ForkIdSpent(Empty {}), RefusalEffect::NotApplied);
        assert!(matches!(reply.reason(), Some(Reason::ForkIdSpent(_))));
        reply.error.as_mut().unwrap().key_state = KeyState::Occupied.into();
        assert!(matches!(reply.reason(), Some(Reason::KeyConflict(_))));
    }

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
    fn a_retry_without_evidence_requires_the_original_position() {
        let mut reply = Refusal::new(Reason::KeyExpired(Empty {}), RefusalEffect::MayHaveApplied);
        let error = reply.error.as_mut().unwrap();
        error.key_state = KeyState::Unverifiable.into();
        error.receipt_position = None;
        assert!(reply.reason().is_none());
        reply.error.as_mut().unwrap().receipt_position = Some(17);
        assert!(matches!(reply.reason(), Some(Reason::RetryUnverifiable(retry)) if retry.position == 17));
    }

    #[test]
    fn a_key_conflict_needs_an_occupied_key_and_consistent_effects() {
        let mut reply = Refusal::new(Reason::KeyConflict(Empty {}), RefusalEffect::NotApplied);
        assert_eq!(reply.error.as_ref().unwrap().key_state(), KeyState::Occupied);
        assert!(matches!(reply.reason(), Some(Reason::KeyConflict(_))));
        reply.error.as_mut().unwrap().fork_id_spent = true;
        assert!(matches!(reply.reason(), Some(Reason::KeyConflict(_))));
        reply.effect = 2;
        assert!(reply.reason().is_none());
    }
}
