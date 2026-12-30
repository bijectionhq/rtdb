#![feature(proc_macro_hygiene)]

extern crate self as rtdb_budget;
extern crate self as rtdb_erase_ledger;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_format;
extern crate self as rtdb_tx_contract;
extern crate self as rtdb_read;
extern crate self as rtdb_bounds;
extern crate self as rtdb_submit;
extern crate self as rtdb_value;
extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_domain;

// A type that no checked function looks into has an opaque carrier of its own here, so each varies on its own.
#[vstd::prelude::verus_verify]
#[derive(Clone, Debug)]
pub struct Payload<const FIELD: usize>(Vec<u8>);

pub mod error {
    pub type Anomaly = crate::Payload<1>;
    pub type Result<T> = std::result::Result<T, Anomaly>;
}
pub mod id {
    pub type EntityId = crate::Payload<2>;
    pub type Place = crate::Payload<3>;
    pub type TableRef = crate::Payload<4>;
}
pub mod scope { pub type DecisionScope = crate::Payload<5>; }
pub mod retry_identity { pub type RetryIdentity = crate::Payload<6>; }
pub mod submit {
    pub type Submit = crate::Payload<7>;
    pub type SubmitWork = crate::Payload<8>;
    pub use crate::incarnation::DatabaseIncarnation;
    pub mod decision { pub type Binding = crate::Payload<10>; }
}
pub mod owner_counter { pub type CounterActor = crate::Payload<12>; }
pub mod filter { pub type Predicate = crate::Payload<13>; }
pub mod reservation { pub type Turn = crate::Payload<14>; }
pub mod query_witness { pub type QueryReplay = crate::Payload<15>; }
pub mod history { pub type StagingRootEdit = crate::Payload<17>; }
pub mod memory { pub type MemoryReservation = crate::Payload<18>; }
pub mod event { pub type EventAdmission = crate::Payload<19>; }
pub mod looked_up { pub type OwnAnswers = crate::Payload<33>; }
pub mod adapter { pub type AppendMark = crate::Payload<20>; }
pub mod valid_time { pub type ValidTime = crate::Payload<21>; }

#[path = "../../../rust/crates/scalar/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/tx-derive/src/model/effect_use.rs"]
pub mod effect_use;
#[path = "../../../rust/crates/tx-derive/src/model/effects.rs"]
pub mod effects;
#[path = "../../../rust/crates/tx-derive/src/model/submission.rs"]
pub mod submission;

pub mod model {
    pub use crate::submission::AdapterSubmission;
    pub use crate::{effect_use, effects};
    pub type AnswerFloor = crate::Payload<22>;
    pub type Declaration = crate::Payload<24>;
    pub type Guard = crate::Payload<28>;
    pub type OpenedWitness = crate::Payload<29>;
    pub type PlacedEntity = crate::Payload<30>;
    pub type Row = crate::Payload<31>;
    pub type Window = crate::Payload<32>;
}

// Admission compares both the database identity and the marker of each part.
#[path = "../../../rust/crates/value/src/record_field.rs"]
pub mod record_field;
#[path = "../../../rust/crates/value/src/database/identity.rs"]
pub mod database;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut_line.rs"]
mod cut_line;
#[path = "../../../rust/crates/storage-encoding/src/coord/cut.rs"]
mod cut;
#[path = "../../../rust/crates/storage-encoding/src/coord/basis.rs"]
mod basis;
#[path = "../../../rust/crates/submit/src/submit/incarnation.rs"]
mod incarnation;
#[path = "../../../rust/crates/tx-derive/src/transact_step.rs"]
mod transact_step;
#[path = "../../../rust/crates/tx-derive/src/publication/admission/admission_step.rs"]
mod admission_step;

use cut::Cut;
use database::Version;
mod coord {
    pub use crate::cut::Cut;
}

mod laws;

fn main() {}
