#![feature(proc_macro_hygiene)]

extern crate self as rtdb_budget;
extern crate self as rtdb_erase_ledger;
extern crate self as rtdb_fold_persisted;
extern crate self as rtdb_format;
extern crate self as rtdb_tx_contract;
extern crate self as rtdb_typed_engine;
extern crate self as rtdb_typed_model;
extern crate self as rtdb_value;
extern crate self as rtdb_domain;

// A type that no checked function looks into has an opaque carrier of its own here, so each varies on its own.
pub struct Payload<const FIELD: usize>(Vec<u8>);

#[path = "../../../rust/crates/domain/src/admission/client_tag/tag.rs"]
pub mod admission;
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
    pub type FamilyHoldVersion = crate::Payload<9>;
    pub mod decision { pub type Binding = crate::Payload<10>; }
}
pub mod generation_floor { pub type GenerationLease = crate::Payload<11>; }
pub mod fence { pub type FenceActor = crate::Payload<12>; }
pub mod filter { pub type Predicate = crate::Payload<13>; }
pub mod reservation { pub type Turn = crate::Payload<14>; }
pub mod recorded_answer { pub type RecordedAnswer = crate::Payload<15>; }
pub mod erase { pub mod binding { pub type AdoptionEvidence = crate::Payload<16>; } }
pub mod history { pub type StagingRootEdit = crate::Payload<17>; }
pub mod memory { pub type MemoryReservation = crate::Payload<18>; }
pub mod event { pub type EventAdmission = crate::Payload<19>; }
pub mod looked_up { pub type OwnAnswers = crate::Payload<33>; }
pub mod adapter { pub type AppendMark = crate::Payload<20>; }
pub mod premises { pub type FencePremises = crate::Payload<27>; }
pub mod valid_time { pub type ValidTime = crate::Payload<21>; }

#[path = "../../../rust/crates/value/src/timestamp.rs"]
pub mod timestamp;
#[path = "../../../rust/crates/tx/src/model/effect_use.rs"]
pub mod effect_use;
#[path = "../../../rust/crates/tx/src/model/effects.rs"]
pub mod effects;
#[path = "../../../rust/crates/tx/src/model/submission.rs"]
pub mod submission;

pub mod model {
    pub use crate::{effect_use, effects};
    pub type AnswerFloor = crate::Payload<22>;
    pub type BindingRetirement = crate::Payload<23>;
    pub type Declaration = crate::Payload<24>;
    pub type FenceAdmission = crate::Payload<25>;
    pub type FenceGate = crate::Payload<26>;
    pub type Guard = crate::Payload<28>;
    pub type OpenedWitness = crate::Payload<29>;
    pub type PlacedEntity = crate::Payload<30>;
    pub type Row = crate::Payload<31>;
    pub type Window = crate::Payload<32>;
}

mod laws;

fn main() {}
