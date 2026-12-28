use rtdb_index::lifecycle::SectionCoverage;
use rtdb_typed_model::{model::{TableName, Value}, submit::{Capacity, Head, Refusal, WindowSide}};
use rtdb_storage_encoding::coord::{DatabaseId, LogCut, LogId, Version};
use rtdb_value::timestamp::Timestamp;

use crate::RefusalKind;

impl From<&Refusal> for RefusalKind {
    fn from(refusal: &Refusal) -> Self {
        Self::classify(refusal)
    }
}

/// C6 fixtures for refusal delivery, including clock, history and receipt states that require fault injection.
pub fn refusal_catalogue() -> Vec<(RefusalKind, Refusal)> {
    use rtdb_typed_model::fence::{FenceId, FenceKey, FenceLineage, FenceNamespace, FenceRefusal};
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
        (Kind::OutsideWindow, Refusal::OutsideWindow(WindowSide::Early)),
        (Kind::NotAfterPredecessor, Refusal::NotAfterPredecessor { predecessor: Timestamp(10) }),
        (Kind::LeadsTooFar, Refusal::LeadsTooFar),
        (Kind::ClockExhausted, Refusal::ClockExhausted),
        (Kind::BasisRetired, Refusal::BasisRetired { guard: 1, floor: Version(2) }),
        (Kind::BasisAfterPredecessor, Refusal::BasisAfterPredecessor { guard: 1, predecessor: Version(2) }),
        (Kind::AssertFailed, Refusal::AssertFailed { guard: 1, competitor: Some(7) }),
        (Kind::CounterBound, Refusal::CounterBound { mutation: 2 }),
        (Kind::CounterType, Refusal::CounterType { mutation: 2 }),
        (Kind::ZeroVector, Refusal::ZeroVector { mutation: 2 }),
        (Kind::Expired, Refusal::Expired { mutation: 2 }),
        (Kind::UnknownTable, Refusal::UnknownTable { table: table.clone() }),
        (Kind::IndexBuilding, Refusal::IndexBuilding {
            mutation: 2,
            coverage: SectionCoverage { held: 3, missing: 1, owners: 2 },
        }),
        (Kind::InvalidMutation, Refusal::InvalidMutation { mutation: 2 }),
        (Kind::IncompatibleDefinition, Refusal::IncompatibleDefinition { mutation: 2, table: table.clone() }),
        (Kind::RetryUnverifiable, Refusal::RetryUnverifiable { position: Version(3) }),
        (Kind::KeyConflict, Refusal::KeyConflict),
        (Kind::KeyExpired, Refusal::KeyExpired),
        (Kind::InvalidKey, Refusal::InvalidKey),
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
            Capacity::refused(table.clone(), "seats".to_owned(), vec![Value::Utf8("l".to_owned())], true),
        ),
    ]
}
