#![feature(proc_macro_hygiene)]
#![allow(dead_code)]

extern crate self as rtdb_schema;

extern crate self as rtdb_client_api;
extern crate self as rtdb_conformance;
extern crate self as rtdb_adapter_api;

pub mod v1 {
    pub mod tables {
        pub struct Table { pub schema: String, pub name: String }
        pub struct UnknownTable { pub table: Option<Table> }
        pub struct AssertFailed { pub guard_index: Option<u32> }
        pub enum Reason {
            AppendEnvelopeExceeded(u64), LimitExceeded(u64), Other(u64),
            UnknownTable(UnknownTable), AssertFailed(AssertFailed), InvalidRequest(u64),
        }
    }
}

// Only the variant is observed. Uninspected payloads and unrecognised shapes are opaque.
pub mod model {
    pub struct F64(pub u64);
    pub struct TableDef(pub u64);
    pub struct TableName(pub u64);
}
pub mod submit {
    use super::model::{TableDef, TableName};
    pub struct Head(pub u64);
    pub enum Refusal {
        OutsideWindow(u64),
        NotAfterPredecessor { payload: u64 },
        LeadsTooFar,
        ClockExhausted,
        BasisRetired { payload: u64 },
        BasisAfterPredecessor { payload: u64 },
        AssertFailed { payload: u64 },
        CounterBound { payload: u64 },
        CounterType { payload: u64 },
        ZeroVector { payload: u64 },
        Expired { payload: u64 },
        UnknownTable { payload: u64 },
        IndexBuilding { payload: u64 },
        InvalidMutation { payload: u64 },
        IncompatibleDefinition { payload: u64 },
        RetryUnverifiable { payload: u64 },
        KeyConflict,
        KeyExpired,
        InvalidKey,
        Erased { payload: u64 },
        HistoryRegressed { payload: u64 },
        EvidenceUnavailable,
        BoundUnread { payload: u64 },
        UniqueUnread(u64),
        StoredContradiction { payload: u64 },
        ReservationDeferred { payload: u64 },
        CapacityExceeded(u64),
        Unauthorized,
        Unsupported { payload: u64 },
        Duplicate { payload: u64 },
        ConstraintAboveWriter,
        ProtectedRowUnreadable,
        InvalidReadWitness { payload: u64 },
        ErasedAggregateField,
        InvalidPredicate { payload: u64 },
        GlobalChanged,
        GlobalChangedAt { payload: u64 },
        IncarnationChanged,
    }
    pub enum Mutation {
        Define(TableDef),
        DefineGoverned { def: TableDef, visibility: u64 },
        DefineWithCoverage { def: TableDef, visibility: u64, uncovered_fields: u64 },
        DropTable { table: TableName, permit: u64 },
        Other(u64),
    }
}
#[derive(Clone, Copy)]
pub struct Version(pub u64);
pub enum ReadAt { Head, Exact(Version), AtLeast(Version) }
pub struct ChangePage(pub u64);
pub enum Feed { Page(ChangePage), Restored(u64), Expired(u64) }
pub enum ChangeEvent {
    Row { change: changes::RowChange, replaced: u64 },
    ErasedRange { payload: u64 },
    Unnamed { table: u64 },
}
pub mod changes {
    use super::Version;
    pub struct RowChange {
        pub table: super::model::TableName,
        pub place: Vec<u8>,
        pub id: Vec<u8>,
        pub before: Vec<u64>,
        pub action: ChangeAction,
    }
    pub struct ChangeGroup<T = RowChange> {
        pub at: Version,
        pub events: Vec<T>,
    }
    pub enum ChangeAction<Image = u64> { InstantSeries(u64), Put(Image), Touched, Delete, Erased, ErasedAddress, Schema }
}
pub struct Change {
    pub matched: Option<u32>,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    pub before: Vec<u64>,
    pub action: changes::ChangeAction,
}
pub struct Described(pub u64);
pub mod query {
    pub struct Group(pub u64);
    pub struct FusedHit<R> { pub row: R, pub metadata: u64 }
    pub struct RankedPage<R, D> {
        pub rows: Vec<(R, super::model::F64)>,
        pub resume: Option<u64>,
        pub footprint: D,
    }
    pub enum Answer<R, C, D> {
        Rows { rows: Vec<R>, resume: Option<u64> },
        Ranked(RankedPage<R, D>),
        Nearest { page: RankedPage<R, D>, served: u64 },
        Fused { page: RankedPage<FusedHit<R>, D>, served: u64 },
        Count(u64),
        Groups(Vec<Group>),
        Total { count: u64, sums: Vec<i128> },
        Described(super::Described),
        SectionRows { rows: Vec<R>, resume: C },
        Other(u64),
    }
    pub enum Shape {
        Rows { payload: u64 }, PrimaryRows { payload: u64 }, Text { payload: u64 },
        Spatial { payload: u64 }, Vector { payload: u64 }, Fuse { payload: u64 }, Other(u64),
    }
}
pub mod interest {
    pub enum ChangeProjection { Full, Ids, Columns(u64) }
}
pub struct Applied(pub u64);
pub struct Rejection(pub u64);
pub enum ClientDecision {
    Applied(Applied),
    Validated { head: submit::Head },
    Refused { refusal: Rejection, recorded: bool, receipt: Option<u64> },
}
pub enum Expected {
    Applied { mark: u64, adds: Vec<i64> },
    Replay(u64),
    Validated,
    Refused(Refusal),
    Read(ReadAnswer),
    Rows { cells: u64 },
    Other(u64),
}
pub enum Database { Parent, Fork }
pub struct Receipt { pub position: u64 }
use submit::Refusal;
pub enum Decision { Applied(Receipt), Validated, Refused(Refusal), }
pub enum ReadAnswer { Count(u64), Rows(u64), Ranked(u64), Nearest(u64), Fused(u64), InvalidQuery, UnknownTable, Other(u64) }

#[path = "../../../rust/crates/conformance/src/checks.rs"]
mod checks;

#[path = "../../../rust/crates/conformance/src/kind.rs"]
mod kind;

#[path = "../../../rust/crates/acceptance/tests/family_conformance/adapter/rules.rs"]
mod rules;

fn main() {}
