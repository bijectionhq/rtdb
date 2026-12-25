use rtdb_index::lifecycle::SectionCoverage;
use rtdb_typed::{
    model::{TableName, Value},
    submit::{Capacity, Head, Refusal, SubmitSite, WindowSide},
};
use rtdb_value::{
    coord::{DatabaseId, LogCut, LogId, Version},
    timestamp::Timestamp,
};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum RefusalKind {
    OutsideWindow,
    NotAfterPredecessor,
    LeadsTooFar,
    ClockExhausted,
    BasisRetired,
    BasisAfterPredecessor,
    AssertFailed,
    CounterBound,
    CounterType,
    ZeroVector,
    RowDeadline,
    Expired,
    RowAbsent,
    UnknownTable,
    IndexBuilding,
    StageHeld,
    InvalidMutation,
    IncompatibleDefinition,
    RetryUnverifiable,
    KeyConflict,
    KeyExpired,
    InvalidKey,
    UnitIdTooShort,
    HoldUnfound,
    Erased,
    GenerationBelowFloor,
    HistoryRegressed,
    EvidenceUnavailable,
    StoredContradiction,
    ReservationDeferred,
    ProtectedRowUnreadable,
    InvalidReadWitness,
    ErasedAggregateField,
    InvalidPredicate,
    CapacityExceeded,
    Unauthorized,
    Unsupported,
    Duplicate,
    ConstraintAboveWriter,
    FenceFenced,
    FencesUnconfirmed,
    FencesUnenrolled,
    IncarnationChanged,
    GlobalChanged,
    BindingClosed,
    BindingConflict,
    BindingProposalExpired,
    BindingProbeRetired,
    Reaction,
    At,
}

impl From<&Refusal> for RefusalKind {
    fn from(refusal: &Refusal) -> Self {
        match refusal {
            Refusal::OutsideWindow(_) => Self::OutsideWindow,
            Refusal::NotAfterPredecessor { .. } => Self::NotAfterPredecessor,
            Refusal::LeadsTooFar => Self::LeadsTooFar,
            Refusal::ClockExhausted => Self::ClockExhausted,
            Refusal::BasisRetired { .. } => Self::BasisRetired,
            Refusal::BasisAfterPredecessor { .. } => Self::BasisAfterPredecessor,
            Refusal::AssertFailed { .. } => Self::AssertFailed,
            Refusal::CounterBound { .. } => Self::CounterBound,
            Refusal::CounterType { .. } => Self::CounterType,
            Refusal::ZeroVector { .. } => Self::ZeroVector,
            Refusal::RowDeadline { .. } => Self::RowDeadline,
            Refusal::Reaction(_) => Self::Reaction,
            Refusal::Expired { .. } => Self::Expired,
            Refusal::RowAbsent { .. } => Self::RowAbsent,
            Refusal::UnknownTable { .. } => Self::UnknownTable,
            Refusal::IndexBuilding { .. } => Self::IndexBuilding,
            Refusal::StageHeld { .. } => Self::StageHeld,
            Refusal::InvalidMutation { .. } => Self::InvalidMutation,
            Refusal::IncompatibleDefinition { .. } => Self::IncompatibleDefinition,
            Refusal::RetryUnverifiable { .. } => Self::RetryUnverifiable,
            Refusal::KeyConflict => Self::KeyConflict,
            Refusal::KeyExpired => Self::KeyExpired,
            Refusal::InvalidKey => Self::InvalidKey,
            Refusal::UnitIdTooShort => Self::UnitIdTooShort,
            Refusal::HoldUnfound { .. } => Self::HoldUnfound,
            Refusal::Erased { .. } => Self::Erased,
            Refusal::GenerationBelowFloor { .. } => Self::GenerationBelowFloor,
            Refusal::HistoryRegressed { .. } => Self::HistoryRegressed,
            Refusal::EvidenceUnavailable | Refusal::BoundUnread { .. } | Refusal::UniqueUnread(_) | Refusal::ScopedHoldersUnread(_)
            | Refusal::ArmObservationsUnread(_) | Refusal::HoldDestinationsUnread(_) | Refusal::BindingUnread { .. } | Refusal::BindingParked => Self::EvidenceUnavailable,
            Refusal::StoredContradiction { .. } => Self::StoredContradiction,
            Refusal::ReservationDeferred { .. } => Self::ReservationDeferred,
            Refusal::CapacityExceeded(_) => Self::CapacityExceeded,
            Refusal::Unauthorized => Self::Unauthorized,
            Refusal::Unsupported { .. } => Self::Unsupported,
            Refusal::Duplicate { .. } => Self::Duplicate,
            Refusal::ScopedEvidenceMoved => Self::EvidenceUnavailable,
            Refusal::ConstraintAboveWriter => Self::ConstraintAboveWriter,
            Refusal::ProtectedRowUnreadable => Self::ProtectedRowUnreadable,
            Refusal::InvalidReadWitness { .. } => Self::InvalidReadWitness,
            Refusal::ErasedAggregateField => Self::ErasedAggregateField,
            Refusal::InvalidPredicate { .. } => Self::InvalidPredicate,
            Refusal::Fence(cause) => match cause {
                rtdb_typed::fence::FenceRefusal::Fenced { .. } => Self::FenceFenced,
                rtdb_typed::fence::FenceRefusal::FencesUnconfirmed { .. } => Self::FencesUnconfirmed,
                rtdb_typed::fence::FenceRefusal::FencesUnenrolled { .. } => Self::FencesUnenrolled,
            },
            Refusal::GlobalChanged | Refusal::GlobalChangedAt { .. } => Self::GlobalChanged,
            Refusal::BindingClosed { .. } => Self::BindingClosed,
            Refusal::BindingConflict { .. } => Self::BindingConflict,
            Refusal::BindingProposalExpired { .. } => Self::BindingProposalExpired,
            Refusal::BindingProbeRetired => Self::BindingProbeRetired,
            Refusal::DescendantBindingUnread { .. } => Self::EvidenceUnavailable,
            Refusal::IncarnationChanged => Self::IncarnationChanged,
            Refusal::At { .. } => Self::At,
        }
    }
}

/// C6 fixtures for refusal delivery, including clock, history and receipt states that require fault injection.
pub fn refusal_catalogue() -> Vec<(RefusalKind, Refusal)> {
    use rtdb_typed::fence::{FenceId, FenceKey, FenceLineage, FenceNamespace, FenceRefusal};
    use rtdb_value::coord::DatabaseId;
    use RefusalKind as Kind;
    let table = TableName::new("app", "records").expect("a conformance table name");
    let fence = FenceId {
        namespace: FenceNamespace([5; 32]),
        key: FenceKey { lineage: FenceLineage::first(DatabaseId([4; 16])), slot: 2 },
    };
    vec![
        (Kind::FenceFenced, Refusal::Fence(FenceRefusal::Fenced { fence, current: None })),
        (Kind::FencesUnconfirmed, Refusal::Fence(FenceRefusal::FencesUnconfirmed { fence })),
        (Kind::FencesUnenrolled, Refusal::Fence(FenceRefusal::FencesUnenrolled { fence })),
        (Kind::IncarnationChanged, Refusal::IncarnationChanged),
        (
            Kind::OutsideWindow,
            Refusal::OutsideWindow(WindowSide::Early),
        ),
        (
            Kind::NotAfterPredecessor,
            Refusal::NotAfterPredecessor {
                predecessor: Timestamp(10),
            },
        ),
        (Kind::LeadsTooFar, Refusal::LeadsTooFar),
        (Kind::GenerationBelowFloor, Refusal::GenerationBelowFloor {
            mutation: 1, protection: [4; 32], generation: 3,
            floor: rtdb_typed::generation_floor::GenerationFloor::AtLeast(4),
        }),
        (Kind::ClockExhausted, Refusal::ClockExhausted),
        (
            Kind::BasisRetired,
            Refusal::BasisRetired {
                guard: 1,
                floor: Version(2),
            },
        ),
        (
            Kind::BasisAfterPredecessor,
            Refusal::BasisAfterPredecessor {
                guard: 1,
                predecessor: Version(2),
            },
        ),
        (Kind::AssertFailed, Refusal::AssertFailed { guard: 1, competitor: Some(7) }),
        (Kind::CounterBound, Refusal::CounterBound { mutation: 2 }),
        (Kind::CounterType, Refusal::CounterType { mutation: 2 }),
        (Kind::ZeroVector, Refusal::ZeroVector { mutation: 2 }),
        (Kind::RowDeadline, Refusal::RowDeadline { mutation: 2 }),
        (Kind::Expired, Refusal::Expired { mutation: 2 }),
        (Kind::RowAbsent, Refusal::RowAbsent { mutation: 2 }),
        (
            Kind::UnknownTable,
            Refusal::UnknownTable {
                table: table.clone(),
            },
        ),
        (
            Kind::IndexBuilding,
            Refusal::IndexBuilding {
                mutation: 2,
                coverage: SectionCoverage {
                    held: 3,
                    missing: 1,
                    owners: 2,
                },
            },
        ),
        (
            Kind::StageHeld,
            Refusal::StageHeld {
                mutation: 2,
                owner: b"builder".to_vec(),
            },
        ),
        (
            Kind::InvalidMutation,
            Refusal::InvalidMutation { mutation: 2 },
        ),
        (
            Kind::IncompatibleDefinition,
            Refusal::IncompatibleDefinition {
                mutation: 2,
                table: table.clone(),
            },
        ),
        (
            Kind::RetryUnverifiable,
            Refusal::RetryUnverifiable {
                position: Version(3),
            },
        ),
        (Kind::KeyConflict, Refusal::KeyConflict),
        (Kind::KeyExpired, Refusal::KeyExpired),
        (Kind::InvalidKey, Refusal::InvalidKey),
        (Kind::UnitIdTooShort, Refusal::UnitIdTooShort),
        (Kind::HoldUnfound, Refusal::HoldUnfound { mutation: 2, places: vec![0, 3] }),
        (
            Kind::Erased,
            Refusal::Erased {
                mutation: 2,
                unit: b"unit".to_vec(),
            },
        ),
        (
            Kind::HistoryRegressed,
            Refusal::HistoryRegressed {
                head: Head {
                    cut: LogCut {
                        log: LogId::of(DatabaseId([1; 16])),
                        through: Version(2),
                    },
                    time: Some(Timestamp(10)),
                },
            },
        ),
        (Kind::EvidenceUnavailable, Refusal::EvidenceUnavailable),
        (Kind::StoredContradiction, Refusal::StoredContradiction { table: table.clone() }),
        (Kind::Duplicate, Refusal::Duplicate { table: table.clone(), index: "by_value".into(), mutation: Some(0) }),
        (Kind::ConstraintAboveWriter, Refusal::ConstraintAboveWriter),
        (
            Kind::ProtectedRowUnreadable,
            Refusal::ProtectedRowUnreadable,
        ),
        (Kind::InvalidReadWitness, Refusal::InvalidReadWitness { guard: 0, answer_floor: None }),
        (Kind::ErasedAggregateField, Refusal::ErasedAggregateField),
        (Kind::InvalidPredicate, Refusal::InvalidPredicate { detail: "Guard 0: The operand for column n must be Int64, and it is Float64".into() }),
        (
            Kind::CapacityExceeded,
            Capacity::refused(table.clone(), "seats".to_owned(), vec![Value::Utf8("l".to_owned())], true, true),
        ),
        (
            Kind::At,
            Refusal::UnknownTable { table }.at(SubmitSite::Alternative),
        ),
    ]
}
